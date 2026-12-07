package main

import (
	"bytes"
	"flag"
	"fmt"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

var originalServerAddr, proxyPort string
var turnUp int
var verbose bool
var maxInflight int
var ratePerSec int
var proxyGame bool
var maxSessions int
var sessionIdle time.Duration

const (
	A2S_INFO   = 0x54
	A2S_PLAYER = 0x55

	respInfo      = 0x49 // 'I'
	respPlayer    = 0x44 // 'D'
	respChallenge = 0x41

	upstreamTimeout = 2 * time.Second
	maxPacket       = 65535
)

// Tiền tố của gói đơn: 0xFFFFFFFF
var singlePacketHeader = []byte{0xFF, 0xFF, 0xFF, 0xFF}

// Giới hạn số yêu cầu đang xử lý cùng lúc
var inflight chan struct{}

// Giới hạn tốc độ theo IP nguồn (cửa sổ 1 giây)
var (
	rateMu     sync.Mutex
	rateCounts = map[string]int{}
)

func main() {
	flag.StringVar(&originalServerAddr, "address", "localhost:27016", "địa chỉ cổng query thật của server game")
	flag.StringVar(&proxyPort, "port", ":27017", "cổng proxy lắng nghe")
	flag.IntVar(&turnUp, "amount", 10, "số người chơi cộng thêm (0-255)")
	flag.BoolVar(&verbose, "verbose", false, "bật log chi tiết")
	flag.IntVar(&maxInflight, "max-inflight", 256, "số yêu cầu xử lý đồng thời tối đa")
	flag.IntVar(&ratePerSec, "rate", 20, "số gói truy vấn A2S tối đa mỗi giây cho mỗi IP nguồn")
	flag.BoolVar(&proxyGame, "proxy-game", false, "chuyển tiếp cả lưu lượng chơi game (theo phiên) tới -address; gói A2S vẫn được xử lý riêng")
	flag.IntVar(&maxSessions, "max-sessions", 1024, "số phiên game đồng thời tối đa (chỉ dùng với -proxy-game)")
	flag.DurationVar(&sessionIdle, "session-idle", 60*time.Second, "đóng phiên game nếu im lặng quá thời gian này")

	flag.Parse()

	if turnUp < 0 {
		turnUp = 0
	}
	if turnUp > 255 {
		turnUp = 255
	}
	inflight = make(chan struct{}, maxInflight)

	addr, err := net.ResolveUDPAddr("udp", proxyPort)
	if err != nil {
		log.Fatal(err)
	}

	conn, err := net.ListenUDP("udp", addr)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	// Reset bộ đếm tốc độ mỗi giây
	go func() {
		for range time.Tick(time.Second) {
			rateMu.Lock()
			rateCounts = map[string]int{}
			rateMu.Unlock()
		}
	}()

	fmt.Println("Proxy server running on", proxyPort)

	buffer := make([]byte, maxPacket)
	for {
		n, clientAddr, err := conn.ReadFromUDP(buffer)
		if err != nil {
			log.Println("Error reading from UDP:", err)
			continue
		}
		packet := buffer[:n]

		// Gói A2S: xử lý riêng (có giới hạn tốc độ và số yêu cầu đồng thời)
		if isA2SQuery(packet) {
			if !allowRate(clientAddr.IP.String()) {
				continue
			}

			select {
			case inflight <- struct{}{}:
			default:
				continue // quá tải: bỏ gói
			}

			request := make([]byte, n)
			copy(request, packet)
			go func() {
				defer func() { <-inflight }()
				handleRequest(conn, request, clientAddr)
			}()
			continue
		}

		// Mọi gói khác là lưu lượng game: chuyển tiếp nguyên vẹn theo phiên
		if proxyGame {
			forwardGamePacket(conn, packet, clientAddr)
		}
	}
}

// isA2SQuery nhận diện chặt gói truy vấn Steam Server Query để không nhầm với gói game.
func isA2SQuery(p []byte) bool {
	if len(p) < 5 || !bytes.HasPrefix(p, singlePacketHeader) {
		return false
	}
	switch p[4] {
	case A2S_INFO:
		return bytes.HasPrefix(p[5:], []byte("Source Engine Query\x00"))
	case A2S_PLAYER, 0x56: // PLAYER, RULES: FFFFFFFF + loại + challenge (4 byte)
		return len(p) == 9
	}
	return false
}

// ---- Phiên game (UDP có trạng thái theo địa chỉ client) ----

type gameSession struct {
	upstream *net.UDPConn
	last     atomic.Int64 // UnixNano của gói cuối cùng
}

var (
	sessMu   sync.Mutex
	sessions = map[string]*gameSession{}
)

func forwardGamePacket(listener *net.UDPConn, packet []byte, clientAddr *net.UDPAddr) {
	key := clientAddr.String()

	sessMu.Lock()
	sess := sessions[key]
	if sess == nil {
		if len(sessions) >= maxSessions {
			sessMu.Unlock()
			return // hết chỗ: bỏ gói
		}
		serverAddr, err := net.ResolveUDPAddr("udp", originalServerAddr)
		if err != nil {
			sessMu.Unlock()
			log.Println("Error resolving game address:", err)
			return
		}
		up, err := net.DialUDP("udp", nil, serverAddr)
		if err != nil {
			sessMu.Unlock()
			log.Println("Error dialing game server:", err)
			return
		}
		sess = &gameSession{upstream: up}
		sess.last.Store(time.Now().UnixNano())
		sessions[key] = sess
		go pumpFromGame(listener, key, clientAddr, sess)
	}
	sessMu.Unlock()

	sess.last.Store(time.Now().UnixNano())
	if _, err := sess.upstream.Write(packet); err != nil && verbose {
		log.Println("Error writing to game server:", err)
	}
}

// pumpFromGame đọc gói trả về từ game và gửi lại đúng client; tự đóng phiên khi im lặng quá lâu.
func pumpFromGame(listener *net.UDPConn, key string, clientAddr *net.UDPAddr, sess *gameSession) {
	defer func() {
		if r := recover(); r != nil {
			log.Println("Recovered from panic in session:", r)
		}
		sessMu.Lock()
		delete(sessions, key)
		sessMu.Unlock()
		sess.upstream.Close()
	}()

	buf := make([]byte, maxPacket)
	for {
		sess.upstream.SetReadDeadline(time.Now().Add(sessionIdle))
		n, err := sess.upstream.Read(buf)
		if err != nil {
			idle := time.Since(time.Unix(0, sess.last.Load()))
			if ne, ok := err.(net.Error); ok && ne.Timeout() && idle < sessionIdle {
				continue // client vẫn còn hoạt động
			}
			return
		}
		sess.last.Store(time.Now().UnixNano())
		listener.WriteToUDP(buf[:n], clientAddr)
	}
}

func allowRate(ip string) bool {
	rateMu.Lock()
	defer rateMu.Unlock()
	rateCounts[ip]++
	return rateCounts[ip] <= ratePerSec
}

func handleRequest(conn *net.UDPConn, request []byte, clientAddr *net.UDPAddr) {
	// Một gói lỗi không được làm chết cả tiến trình
	defer func() {
		if r := recover(); r != nil {
			log.Println("Recovered from panic:", r)
		}
	}()

	if verbose {
		log.Println("Request:", request)
	}

	queryType := request[4]

	response, err := forwardToOriginalServer(request)
	if err != nil {
		log.Println("Error forwarding to original server:", err)
		return
	}

	if verbose {
		log.Println("Response:", response)
	}

	out := response
	switch queryType {
	case A2S_INFO:
		out = modifyInfoResponse(response)
	case A2S_PLAYER:
		out = modifyPlayerResponse(response)
	}
	conn.WriteToUDP(out, clientAddr)
}

func forwardToOriginalServer(request []byte) ([]byte, error) {
	serverAddr, err := net.ResolveUDPAddr("udp", originalServerAddr)
	if err != nil {
		return nil, err
	}

	conn, err := net.DialUDP("udp", nil, serverAddr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	conn.SetDeadline(time.Now().Add(upstreamTimeout))

	if _, err = conn.Write(request); err != nil {
		return nil, err
	}

	response := make([]byte, maxPacket)
	n, err := conn.Read(response)
	if err != nil {
		return nil, err
	}

	return response[:n], nil
}

// readCString trả về vị trí ngay sau ký tự null kết thúc chuỗi, hoặc -1 nếu không hợp lệ.
func readCString(data []byte, offset int) int {
	if offset < 0 || offset >= len(data) {
		return -1
	}
	i := bytes.IndexByte(data[offset:], 0x00)
	if i < 0 {
		return -1
	}
	return offset + i + 1
}

// modifyInfoResponse sửa số người chơi trong A2S_INFO.
// Mọi gói không đúng định dạng (challenge, multi-packet, quá ngắn) được trả nguyên.
func modifyInfoResponse(response []byte) []byte {
	// FFFFFFFF 49 protocol(1) name\0 map\0 folder\0 game\0 appid(2) players(1) max(1)
	if len(response) < 6 || !bytes.HasPrefix(response, singlePacketHeader) || response[4] != respInfo {
		return response
	}

	off := 6                 // sau header(4) + type(1) + protocol(1)
	for i := 0; i < 4; i++ { // name, map, folder, game
		off = readCString(response, off)
		if off < 0 {
			return response
		}
	}

	playersOffset := off + 2 // bỏ qua appid (short)
	if playersOffset+1 >= len(response) {
		return response
	}

	maxPlayers := int(response[playersOffset+1])
	count := int(response[playersOffset]) + turnUp
	if count > maxPlayers {
		count = maxPlayers
	}
	if count < int(response[playersOffset]) { // không bao giờ giảm số thật
		count = int(response[playersOffset])
	}

	modified := make([]byte, len(response))
	copy(modified, response)
	modified[playersOffset] = byte(count)
	return modified
}

// modifyPlayerResponse thêm người chơi giả vào A2S_PLAYER.
// Challenge (0x41), multi-packet và gói lỗi được trả nguyên.
func modifyPlayerResponse(response []byte) []byte {
	// FFFFFFFF 44 count(1) [index(1) name\0 score(4) duration(4)]...
	if len(response) < 6 || !bytes.HasPrefix(response, singlePacketHeader) || response[4] != respPlayer {
		return response
	}

	original := int(response[5])
	add := turnUp
	if original+add > 255 {
		add = 255 - original
	}
	if add <= 0 {
		return response
	}

	modified := make([]byte, len(response), len(response)+add*10)
	copy(modified, response)
	modified[5] = byte(original + add)

	for i := 0; i < add; i++ {
		modified = append(modified, byte(original+i)) // index
		modified = append(modified, 0x00)             // tên rỗng
		modified = append(modified, 0, 0, 0, 0)       // score
		modified = append(modified, 0, 0, 0, 0)       // duration (float 0)
	}

	return modified
}
