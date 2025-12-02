import socket
import time

SERVER = ("127.0.0.1", 8080)
THREADS = 4
N = 1000

def build_csv(n: int) -> bytes:
    row = ",".join(str(j) for j in range(n)) + ";"
    payload = row * n
    return payload.encode("utf-8")

def recv_line(sock: socket.socket) -> str:
    chunks = []
    while True:
        ch = sock.recv(1)
        if not ch:
            raise ConnectionError("server closed")
        if ch == b"\n":
            return b"".join(chunks).decode("utf-8").rstrip("\r")
        chunks.append(ch)

def send_line(sock: socket.socket, text: str) -> None:
    sock.sendall(text.encode("utf-8") + b"\n")

def main():
    data = build_csv(N)
    with socket.create_connection(SERVER) as s:

        send_line(s, "Hi!")
        assert recv_line(s) == "Hello!"

        send_line(s, f"Config:{THREADS}:{len(data)}")
        assert recv_line(s) == "Config accepted"

        s.sendall(data)
        assert recv_line(s) == "Data received"

        send_line(s, "Start processing")
        assert recv_line(s) == "Processing started"

        while True:
            send_line(s, "Check processing status")
            resp = recv_line(s)
            if resp.startswith("Processing completed:"):
                print("Result:", resp)
                break
            print(resp)
            time.sleep(0.005)

if __name__ == "__main__":
    main()
