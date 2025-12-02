package main

import (
	"bufio"
	"flag"
	"fmt"
	"net"
	"strings"
	"time"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "server address")
	threads := flag.Int("threads", 4, "processing threads on server")
	n := flag.Int("n", 1000, "matrix size N (NxN)")
	flag.Parse()

	data := buildCSV(*n)

	conn, err := net.Dial("tcp", *addr)
	must(err)
	defer conn.Close()

	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)

	writeLine(w, "Hi!")
	expectLine(r, "Hello!")

	writeLine(w, fmt.Sprintf("Config:%d:%d", *threads, len(data)))
	expectLine(r, "Config accepted")

	_, err = w.Write(data)
	must(err)
	must(w.Flush())
	expectLine(r, "Data received")

	writeLine(w, "Start processing")
	expectLine(r, "Processing started")

	for {
		writeLine(w, "Check processing status")
		resp, err := readLine(r)
		must(err)
		if strings.HasPrefix(resp, "Processing completed:") {
			fmt.Println("Result:", resp)
			break
		}
		fmt.Println(resp)
		time.Sleep(5 * time.Millisecond)
	}
}

func buildCSV(n int) []byte {
	var b strings.Builder
	for i := 0; i < n; i++ {
		for j := 0; j < n; j++ {
			if j > 0 {
				b.WriteByte(',')
			}
			b.WriteString(fmtInt(j))
		}
		b.WriteByte(';')
	}
	return []byte(b.String())
}

func fmtInt(x int) string { return fmt.Sprintf("%d", x) }

func readLine(r *bufio.Reader) (string, error) {
	s, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	return strings.TrimRight(s, "\r\n"), nil
}
func writeLine(w *bufio.Writer, s string) {
	_, _ = w.WriteString(s)
	_ = w.WriteByte('\n')
	_ = w.Flush()
}
func expectLine(r *bufio.Reader, want string) {
	got, err := readLine(r)
	must(err)
	if got != want {
		panic(fmt.Sprintf("expected %q, got %q", want, got))
	}
}
func must(err error) {
	if err != nil {
		panic(err)
	}
}
