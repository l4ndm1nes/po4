package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

type session struct {
	conn       net.Conn
	r          *bufio.Reader
	w          *bufio.Writer
	cfg        config
	data       []byte
	result     uint64
	doneCh     chan struct{}
	once       sync.Once
	processErr error
}

type config struct {
	threads  int
	dataSize int
}

type part struct {
	start int
	end   int
}

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "TCP listen address")
	flag.Parse()

	ln, err := net.Listen("tcp", *addr)
	must(err)
	fmt.Println("Server listening on", *addr)

	for {
		conn, err := ln.Accept()
		if err != nil {
			fmt.Println("accept error:", err)
			continue
		}
		go handle(conn)
	}
}

func handle(c net.Conn) {
	defer c.Close()
	s := &session{
		conn:   c,
		r:      bufio.NewReader(c),
		w:      bufio.NewWriter(c),
		doneCh: make(chan struct{}),
	}

	remote := c.RemoteAddr().String()
	logf(remote, "connected")

	line, err := readLine(s.r)
	if err != nil {
		logf(remote, "handshake read err: %v", err)
		return
	}
	if line != "Hi!" {
		writeLine(s.w, "Wrong handshake")
		logf(remote, "wrong handshake: %q", line)
		return
	}
	writeLine(s.w, "Hello!")

	line, err = readLine(s.r)
	if err != nil {
		logf(remote, "config read err: %v", err)
		return
	}
	cfg, err := parseConfig(line)
	if err != nil {
		writeLine(s.w, "Wrong config")
		logf(remote, "parse config err: %v", err)
		return
	}
	s.cfg = cfg
	writeLine(s.w, "Config accepted")

	if err := s.readDataExact(); err != nil {
		writeLine(s.w, "Data read error")
		logf(remote, "data read err: %v", err)
		return
	}
	writeLine(s.w, "Data received")

	line, err = readLine(s.r)
	if err != nil {
		logf(remote, "start read err: %v", err)
		return
	}
	if line != "Start processing" {
		writeLine(s.w, "Wrong start processing")
		logf(remote, "unexpected start cmd: %q", line)
		return
	}
	writeLine(s.w, "Processing started")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.process(ctx)

	for {
		line, err = readLine(s.r)
		if err != nil {
			if errors.Is(err, io.EOF) {
				logf(remote, "client closed")
			} else {
				logf(remote, "status read err: %v", err)
			}
			return
		}
		if line != "Check processing status" {
			writeLine(s.w, "Unknown command")
			continue
		}
		select {
		case <-s.doneCh:
			if s.processErr != nil {
				writeLine(s.w, "Processing failed: "+s.processErr.Error())
			} else {
				writeLine(s.w, fmt.Sprintf("Processing completed: %d", s.result))
			}
			return
		default:
			writeLine(s.w, "Processing in progress")
		}
	}
}

func (s *session) readDataExact() error {
	if s.cfg.dataSize <= 0 || s.cfg.dataSize > 500*1024*1024 {
		return fmt.Errorf("invalid dataSize: %d", s.cfg.dataSize)
	}
	buf := make([]byte, s.cfg.dataSize)
	if _, err := io.ReadFull(s.r, buf); err != nil {
		return err
	}
	s.data = buf
	return nil
}

func (s *session) process(ctx context.Context) {
	s.once.Do(func() {
		defer close(s.doneCh)

		text := string(s.data)
		rows := strings.Split(text, ";")

		parts := splitRanges(len(rows), s.cfg.threads)
		var wg sync.WaitGroup
		var mu sync.Mutex
		var sum uint64

		wg.Add(len(parts))
		for _, p := range parts {
			p := p
			go func() {
				defer wg.Done()
				var local uint64
				for i := p.start; i < p.end; i++ {
					row := strings.TrimSpace(rows[i])
					if row == "" {
						continue
					}
					for _, tok := range strings.Split(row, ",") {
						if tok == "" {
							continue
						}
						v, err := strconv.ParseUint(tok, 10, 64)
						if err != nil {
							continue
						}
						local += v
					}
				}
				mu.Lock()
				sum += local
				mu.Unlock()
			}()
		}
		wg.Wait()
		s.result = sum
	})
}

func splitRanges(n, parts int) []part {
	if parts < 1 {
		parts = 1
	}
	if parts > n {
		parts = n
	}
	size := n / parts
	rem := n % parts
	out := make([]part, 0, parts)
	start := 0
	for i := 0; i < parts; i++ {
		end := start + size
		if i < rem {
			end++
		}
		out = append(out, part{start, end})
		start = end
	}
	return out
}

func parseConfig(line string) (config, error) {
	if !strings.HasPrefix(line, "Config:") {
		return config{}, fmt.Errorf("bad prefix")
	}
	rest := strings.TrimPrefix(line, "Config:")
	chunks := strings.Split(rest, ":")
	if len(chunks) != 2 {
		return config{}, fmt.Errorf("bad arity")
	}
	thr, err := strconv.Atoi(chunks[0])
	if err != nil || thr <= 0 {
		return config{}, fmt.Errorf("bad threads")
	}
	ds, err := strconv.Atoi(chunks[1])
	if err != nil || ds <= 0 {
		return config{}, fmt.Errorf("bad data_size")
	}
	return config{threads: thr, dataSize: ds}, nil
}

func readLine(r *bufio.Reader) (string, error) {
	var b strings.Builder
	deadline := time.Now().Add(2 * time.Minute)
	for {
		if time.Now().After(deadline) {
			return "", fmt.Errorf("read line timeout")
		}
		ch, err := r.ReadByte()
		if err != nil {
			return "", err
		}
		if ch == '\n' {
			return strings.TrimRight(b.String(), "\r"), nil
		}
		b.WriteByte(ch)
	}
}

func writeLine(w *bufio.Writer, s string) {
	_, _ = w.WriteString(s)
	_ = w.WriteByte('\n')
	_ = w.Flush()
}

func logf(peer string, f string, a ...any) {
	fmt.Printf("[%s] %s\n", peer, fmt.Sprintf(f, a...))
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
