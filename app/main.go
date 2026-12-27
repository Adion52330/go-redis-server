package main

import (
	"bufio"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Ensures gofmt doesn't remove the "net" and "os" imports in stage 1 (feel free to remove this!)
type Replica struct {
	conn      net.Conn
	ackOffset int
}

var (
	replicas   []*Replica
	replicasMu sync.Mutex
	ackCh      = make(chan struct{}, 100) // Signals whenever any replica sends an ACK
)

var (
	masterReplID     = "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb"
	masterReplOffset = 0
)

var (
	replicas   []net.Conn
	replicasMu sync.Mutex
)

var allowedInSubscribedMode = map[string]bool{
	"SUBSCRIBE":    true,
	"UNSUBSCRIBE":  true,
	"PSUBSCRIBE":   true,
	"PUNSUBSCRIBE": true,
	"PING":         true,
	"QUIT":         true,
	"RESET":        true,
}

var (
	db   = make(map[string]string)
	dbMu sync.RWMutex

	config   = make(map[string]string)
	configMu sync.RWMutex

	aofFile *os.File
	aofMu   sync.Mutex

	channels   = make(map[string]map[net.Conn]bool)
	channelsMu sync.RWMutex
)

func initConfig() {
	cwd, err := os.Getwd()
	if err != nil {
		cwd = "."
	}

	dir := flag.String("dir", cwd, "working directory")
	port := flag.String("port", "6379", "server port")
	replicaof := flag.String("replicaof", "", "master host and port")
	appendonly := flag.String("appendonly", "no", "enable AOF")
	appenddirname := flag.String("appenddirname", "appendonlydir", "AOF directory name")
	appendfilename := flag.String("appendfilename", "appendonly.aof", "AOF file name")
	appendfsync := flag.String("appendfsync", "everysec", "AOF fsync policy")

	flag.Parse()

	config = map[string]string{
		"dir":            *dir,
		"port":           *port,
		"replicaof":      *replicaof,
		"appendonly":     *appendonly,
		"appenddirname":  *appenddirname,
		"appendfilename": *appendfilename,
		"appendfsync":    *appendfsync,
	}

	if config["appendonly"] == "yes" {
		aofDir := filepath.Join(config["dir"], config["appenddirname"])
		if err := os.MkdirAll(aofDir, 0755); err != nil {
			fmt.Println("Failed to create AOF directory:", err)
			os.Exit(1)
		}

		manifestPath := filepath.Join(aofDir, config["appendfilename"]+".manifest")
		aofFileName := config["appendfilename"] + ".1.incr.aof"

		if data, err := os.ReadFile(manifestPath); err == nil {
			// Manifest already exists: find the active incremental ("type i") file
			for _, line := range strings.Split(string(data), "\n") {
				fields := strings.Fields(line)
				if len(fields) >= 6 && fields[0] == "file" && fields[5] == "i" {
					aofFileName = fields[1]
					break
				}
			}
		} else if os.IsNotExist(err) {
			manifestContent := fmt.Sprintf("file %s seq 1 type i\n", aofFileName)
			if err := os.WriteFile(manifestPath, []byte(manifestContent), 0644); err != nil {
				fmt.Println("Failed to create AOF manifest file:", err)
				os.Exit(1)
			}
		} else {
			fmt.Println("Failed to read AOF manifest file:", err)
			os.Exit(1)
		}

		aofFilePath := filepath.Join(aofDir, aofFileName)
		replayAOF(aofFilePath)

		f, err := os.OpenFile(aofFilePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
		if err != nil {
			fmt.Println("Failed to open AOF file:", err)
			os.Exit(1)
		}
		aofFile = f
	}

}

func connectToMaster(replicaof string) {
	parts := strings.Fields(replicaof)
	if len(parts) != 2 {
		fmt.Println("Invalid replicaof value:", replicaof)
		return
	}

	masterAddr := net.JoinHostPort(parts[0], parts[1])
	conn, err := net.Dial("tcp", masterAddr)
	if err != nil {
		fmt.Println("Failed to connect to master:", err)
		return
	}
	defer conn.Close()

	reader := bufio.NewReader(conn)

	// Step 1: Send PING
	if _, err := conn.Write([]byte("*1\r\n$4\r\nPING\r\n")); err != nil {
		fmt.Println("Failed to send PING to master:", err)
		return
	}
	if _, err := reader.ReadString('\n'); err != nil {
		fmt.Println("Failed to read PING response from master:", err)
		return
	}

	// Step 2a: Send REPLCONF listening-port <PORT>
	configMu.RLock()
	port := config["port"]
	configMu.RUnlock()

	replConfPort := fmt.Sprintf("*3\r\n$8\r\nREPLCONF\r\n$14\r\nlistening-port\r\n$%d\r\n%s\r\n", len(port), port)
	if _, err := conn.Write([]byte(replConfPort)); err != nil {
		fmt.Println("Failed to send REPLCONF listening-port:", err)
		return
	}
	if _, err := reader.ReadString('\n'); err != nil {
		fmt.Println("Failed to read REPLCONF listening-port response:", err)
		return
	}

	// Step 2b: Send REPLCONF capa psync2
	replConfCapa := "*3\r\n$8\r\nREPLCONF\r\n$4\r\ncapa\r\n$6\r\npsync2\r\n"
	if _, err := conn.Write([]byte(replConfCapa)); err != nil {
		fmt.Println("Failed to send REPLCONF capa psync2:", err)
		return
	}
	if _, err := reader.ReadString('\n'); err != nil {
		fmt.Println("Failed to read REPLCONF capa psync2 response:", err)
		return
	}

	psyncCmd := "*3\r\n$5\r\nPSYNC\r\n$1\r\n?\r\n$2\r\n-1\r\n"
	if _, err := conn.Write([]byte(psyncCmd)); err != nil {
		fmt.Println("Failed to send PSYNC:", err)
		return
	}

	// Read the +FULLRESYNC <REPL_ID> 0 response line
	if _, err := reader.ReadString('\n'); err != nil {
		fmt.Println("Failed to read PSYNC response from master:", err)
		return
	}

	// Read and discard the RDB file: $<length>\r\n<binary_contents> (no trailing \r\n)
	rdbHeader, err := reader.ReadString('\n')
	if err != nil {
		fmt.Println("Failed to read RDB header:", err)
		return
	}
	rdbHeader = strings.TrimSuffix(rdbHeader, "\r\n")
	if strings.HasPrefix(rdbHeader, "$") {
		rdbLen, err := strconv.Atoi(rdbHeader[1:])
		if err != nil {
			fmt.Println("Invalid RDB length:", err)
			return
		}
		if _, err := io.CopyN(io.Discard, reader, int64(rdbLen)); err != nil {
			fmt.Println("Failed to read RDB contents:", err)
			return
		}
	}

	// Continuously read and apply propagated commands from the master silently
	offset := 0
	for {
		args, cmdBytes, err := parseRESPCommandWithSize(reader)
		if err == io.EOF {
			return
		}
		if err != nil {
			fmt.Println("Error parsing command from master:", err)
			return
		}
		if len(args) == 0 {
			continue
		}

		switch strings.ToUpper(args[0]) {
		case "SET":
			if len(args) >= 3 {
				key, val := args[1], args[2]
				dbMu.Lock()
				db[key] = val
				dbMu.Unlock()

				if len(args) >= 5 && strings.ToUpper(args[3]) == "PX" {
					if expiry, err := time.ParseDuration(args[4] + "ms"); err == nil {
						time.AfterFunc(expiry, func() {
							dbMu.Lock()
							delete(db, key)
							dbMu.Unlock()
						})
					}
				}
			}

		case "REPLCONF":
			if len(args) >= 2 && strings.ToUpper(args[1]) == "GETACK" {
				offsetStr := strconv.Itoa(offset)
				ack := fmt.Sprintf("*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n$%d\r\n%s\r\n", len(offsetStr), offsetStr)
				if _, err := conn.Write([]byte(ack)); err != nil {
					fmt.Println("Failed to send REPLCONF ACK:", err)
					return
				}
			}
		}

		// Add this command's byte size after processing so GETACK excludes itself
		offset += cmdBytes
	}
}

func parseRESPCommandWithSize(r *bufio.Reader) ([]string, int, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, 0, err
	}
	bytesRead := len(line)

	trimmed := strings.TrimSuffix(line, "\r\n")
	if !strings.HasPrefix(trimmed, "*") {
		return nil, bytesRead, fmt.Errorf("expected array, got: %q", trimmed)
	}

	count, err := strconv.Atoi(trimmed[1:])
	if err != nil {
		return nil, bytesRead, err
	}

	args := make([]string, 0, count)
	for i := 0; i < count; i++ {
		lenLine, err := r.ReadString('\n')
		if err != nil {
			return nil, bytesRead, err
		}
		bytesRead += len(lenLine)

		lenTrimmed := strings.TrimSuffix(lenLine, "\r\n")
		if !strings.HasPrefix(lenTrimmed, "$") {
			return nil, bytesRead, fmt.Errorf("expected bulk string, got: %q", lenTrimmed)
		}

		strLen, err := strconv.Atoi(lenTrimmed[1:])
		if err != nil {
			return nil, bytesRead, err
		}

		buf := make([]byte, strLen+2) // +2 for trailing \r\n
		n, err := io.ReadFull(r, buf)
		bytesRead += n
		if err != nil {
			return nil, bytesRead, err
		}
		args = append(args, string(buf[:strLen]))
	}
	return args, bytesRead, nil
}

func appendToAOF(rawCmd []byte) {
	if aofFile == nil {
		return
	}
	aofMu.Lock()
	defer aofMu.Unlock()

	if _, err := aofFile.Write(rawCmd); err != nil {
		fmt.Println("Failed to write to AOF:", err)
		return
	}
	if config["appendfsync"] == "always" {
		if err := aofFile.Sync(); err != nil {
			fmt.Println("Failed to sync AOF:", err)
		}
	}
}

func parseRESPCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimSuffix(line, "\r\n")
	if !strings.HasPrefix(line, "*") {
		return nil, fmt.Errorf("expected array, got: %q", line)
	}

	count, err := strconv.Atoi(line[1:])
	if err != nil {
		return nil, err
	}

	args := make([]string, 0, count)
	for i := 0; i < count; i++ {
		lenLine, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		lenLine = strings.TrimSuffix(lenLine, "\r\n")
		if !strings.HasPrefix(lenLine, "$") {
			return nil, fmt.Errorf("expected bulk string, got: %q", lenLine)
		}

		strLen, err := strconv.Atoi(lenLine[1:])
		if err != nil {
			return nil, err
		}

		buf := make([]byte, strLen+2) // +2 for trailing \r\n
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:strLen]))
	}
	return args, nil
}

func replayAOF(path string) {
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return
		}
		fmt.Println("Failed to open AOF for replay:", err)
		os.Exit(1)
	}
	defer f.Close()

	reader := bufio.NewReader(f)
	for {
		args, err := parseRESPCommand(reader)
		if err == io.EOF {
			break
		}
		if err != nil {
			fmt.Println("Error replaying AOF:", err)
			break
		}
		if len(args) == 0 {
			continue
		}

		switch strings.ToUpper(args[0]) {
		case "SET":
			if len(args) >= 3 {
				dbMu.Lock()
				db[args[1]] = args[2]
				dbMu.Unlock()

				if len(args) >= 5 && strings.ToUpper(args[3]) == "PX" {
					if expiry, err := time.ParseDuration(args[4] + "ms"); err == nil {
						key := args[1]
						time.AfterFunc(expiry, func() {
							dbMu.Lock()
							delete(db, key)
							dbMu.Unlock()
						})
					}
				}
			}
		}
	}
}

func propagateToReplicas(rawCmd []byte) {
	replicasMu.Lock()
	defer replicasMu.Unlock()

	masterReplOffset += len(rawCmd)

	active := replicas[:0]
	for _, rep := range replicas {
		if _, err := rep.conn.Write(rawCmd); err != nil {
			continue
		}
		active = append(active, rep)
	}
	replicas = active
}

func main() {
	// You can use print statements as follows for debugging, they'll be visible when running tests.
	fmt.Println("Logs from your program will appear here!")
	initConfig()

	// Uncomment the code below to pass the first stage
	//
	if config["replicaof"] != "" {
		go connectToMaster(config["replicaof"])
	}

	addr := "0.0.0.0:" + config["port"]
	l, err := net.Listen("tcp", addr)

	if err != nil {
		fmt.Println("Failed to bind to port", config["port"])
		os.Exit(1)
	}

	defer l.Close()

	for {
		conn, err := l.Accept()
		if err != nil {
			fmt.Println("Error accepting the connection: ", err)
			continue
		}

		go handleClient(conn)
	}
}

func handleClient(conn net.Conn) {
	defer conn.Close()
	subscribed := make(map[string]bool)

	defer func() {
		channelsMu.Lock()
		for ch := range subscribed {
			delete(channels[ch], conn)
			if len(channels[ch]) == 0 {
				delete(channels, ch)
			}
		}
		channelsMu.Unlock()
		conn.Close()
	}()

	for {
		buf := make([]byte, 1024)
		n, err := conn.Read(buf)
		if err != nil {
			fmt.Println("Error reading from connection: ", err)
			return
		}

		parts := strings.Split(string(buf[:n]), "\r\n")
		if len(parts) < 3 {
			continue
		}
		cmd := strings.ToUpper(parts[2])

		if len(subscribed) > 0 && !allowedInSubscribedMode[cmd] {
			errMsg := fmt.Sprintf(
				"-ERR Can't execute '%s': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context\r\n",
				strings.ToLower(cmd),
			)
			conn.Write([]byte(errMsg))
			continue
		}

		switch cmd {
		case "PING":
			if len(subscribed) > 0 {
				conn.Write([]byte("*2\r\n$4\r\npong\r\n$0\r\n\r\n"))
			} else {
				conn.Write([]byte("+PONG\r\n"))
			}
		case "ECHO":
			if len(parts) >= 5 {
				arg := parts[4]
				conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n", len(arg), arg)))
			}
		case "GET":
			if len(parts) >= 5 {
				dbMu.RLock()
				val, ok := db[parts[4]]
				dbMu.RUnlock()
				if ok {
					conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n", len(val), val)))
				} else {
					conn.Write([]byte("$-1\r\n"))
				}
			}
		case "SET":
			dbMu.Lock()
			db[parts[4]] = parts[6]
			dbMu.Unlock()

			if len(parts) > 8 && strings.ToUpper(parts[8]) == "PX" {
				expiry, err := time.ParseDuration(parts[10] + "ms")
				if err != nil {
					continue
				}
				key := parts[4]
				time.AfterFunc(expiry, func() {
					dbMu.Lock()
					delete(db, key)
					dbMu.Unlock()
				})
			}

			appendToAOF(buf[:n])
			propagateToReplicas(buf[:n])
			conn.Write([]byte("+OK\r\n"))

		case "PUBLISH":
			if len(parts) >= 7 {
				ch := parts[4]
				msg := parts[6]

				// Copy subscriber connections under the read lock so network I/O doesn't block other clients
				channelsMu.RLock()
				subs := make([]net.Conn, 0, len(channels[ch]))
				for subConn := range channels[ch] {
					subs = append(subs, subConn)
				}
				channelsMu.RUnlock()

				payload := []byte(fmt.Sprintf(
					"*3\r\n$7\r\nmessage\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n",
					len(ch), ch, len(msg), msg,
				))

				for _, subConn := range subs {
					subConn.Write(payload)
				}

				conn.Write([]byte(fmt.Sprintf(":%d\r\n", len(subs))))
			}

		case "UNSUBSCRIBE":
			for i := 4; i < len(parts)-1; i += 2 {
				ch := parts[i]
				if ch == "" {
					continue
				}

				if subscribed[ch] {
					delete(subscribed, ch)

					channelsMu.Lock()
					delete(channels[ch], conn)
					if len(channels[ch]) == 0 {
						delete(channels, ch)
					}
					channelsMu.Unlock()
				}

				resp := fmt.Sprintf("*3\r\n$11\r\nunsubscribe\r\n$%d\r\n%s\r\n:%d\r\n", len(ch), ch, len(subscribed))
				conn.Write([]byte(resp))
			}

		case "CONFIG":
			if len(parts) >= 7 && strings.ToUpper(parts[4]) == "GET" {
				param := strings.ToLower(parts[6])
				if param == "" {
					conn.Write([]byte("*0\r\n"))
					continue
				}
				configMu.RLock()
				val, ok := config[param]
				configMu.RUnlock()

				if ok {
					resp := fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(param), param, len(val), val)
					conn.Write([]byte(resp))
				} else {
					conn.Write([]byte("*0\r\n"))
				}
			}
		case "SUBSCRIBE":
			for i := 4; i < len(parts)-1; i += 2 {
				ch := parts[i]
				if ch == "" {
					continue
				}

				channelsMu.Lock()
				if channels[ch] == nil {
					channels[ch] = make(map[net.Conn]bool)
				}
				channels[ch][conn] = true
				channelsMu.Unlock()

				subscribed[ch] = true

				resp := fmt.Sprintf("*3\r\n$9\r\nsubscribe\r\n$%d\r\n%s\r\n:%d\r\n", len(ch), ch, len(subscribed))
				conn.Write([]byte(resp))
			}
		case "INFO":
			section := ""
			if len(parts) >= 5 {
				section = strings.ToLower(parts[4])
			}

			if section == "" || section == "replication" {
				role := "master"
				configMu.RLock()
				if config["replicaof"] != "" {
					role = "slave"
				}
				configMu.RUnlock()

				info := strings.Join([]string{
					"# Replication",
					"role:" + role,
					"master_replid:" + masterReplID,
					fmt.Sprintf("master_repl_offset:%d", masterReplOffset),
				}, "\r\n")
				resp := fmt.Sprintf("$%d\r\n%s\r\n", len(info), info)
				conn.Write([]byte(resp))
			} else {
				conn.Write([]byte("$0\r\n\r\n"))
			}
		case "REPLCONF":
			if len(parts) >= 7 && strings.ToUpper(parts[4]) == "ACK" {
				ackOffset, err := strconv.Atoi(parts[6])
				if err == nil {
					replicasMu.Lock()
					for _, rep := range replicas {
						if rep.conn == conn {
							rep.ackOffset = ackOffset
							break
						}
					}
					replicasMu.Unlock()

					// Non-blocking notify so any waiting WAIT call re-checks immediately
					select {
					case ackCh <- struct{}{}:
					default:
					}
				}
				continue // Do not reply +OK to REPLCONF ACK
			}
			conn.Write([]byte("+OK\r\n"))
		case "PSYNC":
			resp := fmt.Sprintf("+FULLRESYNC %s 0\r\n", masterReplID)
			conn.Write([]byte(resp))

			emptyRDBHex := "524544495330303131fa0972656469732d76657205372e322e30fa0a72656469732d62697473c040fa056374696d65c26d08bc65fa08757365642d6d656dc2b0c41000fa08616f662d62617365c000fff06e3bfec0ff5aa2"
			emptyRDB, err := hex.DecodeString(emptyRDBHex)
			if err != nil {
				fmt.Println("Failed to decode empty RDB:", err)
				continue
			}

			header := fmt.Sprintf("$%d\r\n", len(emptyRDB))
			conn.Write([]byte(header))
			conn.Write(emptyRDB)

			replicasMu.Lock()
			rep := &Replica{conn: conn, ackOffset: 0}
			replicas = append(replicas, rep)
			replicasMu.Unlock()
		case "WAIT":
			if len(parts) < 7 {
				conn.Write([]byte(":0\r\n"))
				continue
			}

			numReplicas, err1 := strconv.Atoi(parts[4])
			timeoutMs, err2 := strconv.Atoi(parts[6])
			if err1 != nil || err2 != nil {
				conn.Write([]byte(":0\r\n"))
				continue
			}

			replicasMu.Lock()
			targetOffset := masterReplOffset
			acked := 0
			for _, rep := range replicas {
				if rep.ackOffset >= targetOffset {
					acked++
				}
			}

			// No pending writes or enough replicas already in sync
			if targetOffset == 0 || acked >= numReplicas || len(replicas) == 0 {
				replicasMu.Unlock()
				conn.Write([]byte(fmt.Sprintf(":%d\r\n", acked)))
				continue
			}

			// Ask lagging replicas for their current offset
			getAckCmd := []byte("*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n")
			for _, rep := range replicas {
				if rep.ackOffset < targetOffset {
					rep.conn.Write(getAckCmd)
				}
			}
			replicasMu.Unlock()

			timer := time.NewTimer(time.Duration(timeoutMs) * time.Millisecond)
			for acked < numReplicas {
				select {
				case <-ackCh:
					replicasMu.Lock()
					acked = 0
					for _, rep := range replicas {
						if rep.ackOffset >= targetOffset {
							acked++
						}
					}
					replicasMu.Unlock()
				case <-timer.C:
					replicasMu.Lock()
					acked = 0
					for _, rep := range replicas {
						if rep.ackOffset >= targetOffset {
							acked++
						}
					}
					replicasMu.Unlock()
					goto doneWait
				}
			}
		doneWait:
			timer.Stop()
			conn.Write([]byte(fmt.Sprintf(":%d\r\n", acked)))
		}
	}
}
