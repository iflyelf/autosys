package profeatures

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

// fakeRedis is an in-process RESP2 server implementing the Redis subset used
// by the HA components. It lets the tests exercise the real RESP client,
// TTLs, SCAN/KEYS, lists/hashes and Pub/Sub without any external service.
type fakeRedis struct {
	ln net.Listener

	mu       sync.Mutex
	strings  map[string]fakeString
	hashes   map[string]map[string]string
	lists    map[string][]string
	expires  map[string]time.Time
	closed   bool
	conns    map[*fakeConn]struct{}
	channels map[string]map[*fakeConn]struct{}

	requiredUser string
	requiredPass string
	infoText     string

	sentinelName string
	sentinelAddr string

	// cluster 非空时该节点作为假 Redis Cluster 的一员参与路由 (见 ha_cluster_test.go)。
	cluster *fakeRedisCluster

	publishCount int
}

type fakeString struct {
	value string
}

type fakeConn struct {
	srv *fakeRedis
	nc  net.Conn
	br  *bufio.Reader
	bw  *bufio.Writer

	writeMu sync.Mutex
	subs    map[string]struct{}
	closed  bool
}

func newFakeRedis(t interface {
	Helper()
	Fatalf(string, ...any)
}) *fakeRedis {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("fake redis listen: %v", err)
	}
	s := &fakeRedis{
		ln:       ln,
		strings:  make(map[string]fakeString),
		hashes:   make(map[string]map[string]string),
		lists:    make(map[string][]string),
		expires:  make(map[string]time.Time),
		conns:    make(map[*fakeConn]struct{}),
		channels: make(map[string]map[*fakeConn]struct{}),
		infoText: "# Server\r\nredis_version:7.4.11\r\n# Memory\r\nused_memory:1234567\r\nused_memory_human:1.18M\r\n",
	}
	go s.acceptLoop()
	return s
}

func (s *fakeRedis) Addr() string { return s.ln.Addr().String() }

func (s *fakeRedis) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	conns := make([]*fakeConn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	_ = s.ln.Close()
	for _, c := range conns {
		_ = c.nc.Close()
	}
}

func (s *fakeRedis) acceptLoop() {
	for {
		nc, err := s.ln.Accept()
		if err != nil {
			return
		}
		c := &fakeConn{
			srv:  s,
			nc:   nc,
			br:   bufio.NewReader(nc),
			bw:   bufio.NewWriter(nc),
			subs: make(map[string]struct{}),
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = nc.Close()
			return
		}
		s.conns[c] = struct{}{}
		s.mu.Unlock()
		go c.serve()
	}
}

func (s *fakeRedis) SetSentinelMaster(addr string) {
	s.mu.Lock()
	s.sentinelAddr = addr
	s.mu.Unlock()
}

func (s *fakeRedis) SetSentinelName(name string) {
	s.mu.Lock()
	s.sentinelName = name
	s.mu.Unlock()
}

func (s *fakeRedis) SetInfo(text string) {
	s.mu.Lock()
	s.infoText = text
	s.mu.Unlock()
}

func (s *fakeRedis) RequireAuth(user, pass string) {
	s.mu.Lock()
	s.requiredUser = user
	s.requiredPass = pass
	s.mu.Unlock()
}

func (s *fakeRedis) PublishCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.publishCount
}

func (s *fakeRedis) existsLocked(key string, now time.Time) bool {
	if exp, ok := s.expires[key]; ok && !now.Before(exp) {
		delete(s.expires, key)
		delete(s.strings, key)
		delete(s.hashes, key)
		delete(s.lists, key)
		return false
	}
	if _, ok := s.strings[key]; ok {
		return true
	}
	if _, ok := s.hashes[key]; ok {
		return true
	}
	if _, ok := s.lists[key]; ok {
		return true
	}
	return false
}

func (s *fakeRedis) cleanupLocked(now time.Time) {
	for key := range s.expires {
		s.existsLocked(key, now)
	}
}

func (s *fakeRedis) keyAlive(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.existsLocked(key, time.Now())
}

func (c *fakeConn) writeReply(reply any) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = c.nc.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if err := writeRESP(c.bw, reply); err != nil {
		return err
	}
	return c.bw.Flush()
}

func writeRESP(w *bufio.Writer, v any) error {
	switch x := v.(type) {
	case nil:
		_, err := w.WriteString("$-1\r\n")
		return err
	case error:
		_, err := w.WriteString("-" + strings.ReplaceAll(x.Error(), "\r\n", " ") + "\r\n")
		return err
	case string:
		_, err := w.WriteString("+" + x + "\r\n")
		return err
	case int:
		_, err := w.WriteString(":" + strconv.Itoa(x) + "\r\n")
		return err
	case int64:
		_, err := w.WriteString(":" + strconv.FormatInt(x, 10) + "\r\n")
		return err
	case []any:
		if _, err := w.WriteString("*" + strconv.Itoa(len(x)) + "\r\n"); err != nil {
			return err
		}
		for _, item := range x {
			if err := writeRESP(w, item); err != nil {
				return err
			}
		}
		return nil
	case []string:
		if _, err := w.WriteString("*" + strconv.Itoa(len(x)) + "\r\n"); err != nil {
			return err
		}
		for _, item := range x {
			if _, err := w.WriteString("$" + strconv.Itoa(len(item)) + "\r\n" + item + "\r\n"); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("unsupported reply type %T", v)
	}
}

func writeBulk(w *bufio.Writer, s string) error {
	_, err := w.WriteString("$" + strconv.Itoa(len(s)) + "\r\n" + s + "\r\n")
	return err
}

func writeArrayBulk(w *bufio.Writer, items []string) error {
	if _, err := w.WriteString("*" + strconv.Itoa(len(items)) + "\r\n"); err != nil {
		return err
	}
	for _, it := range items {
		if err := writeBulk(w, it); err != nil {
			return err
		}
	}
	return nil
}

// bulkReply 区分 simple string 与 bulk string/nil。
type bulkReply struct {
	value string
	ok    bool
}

type intReply struct{ value int64 }

type arrayReply struct{ items []any }

func writeAnyRESP(c *fakeConn, reply any) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	_ = c.nc.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if err := encodeReply(c.bw, reply); err != nil {
		return err
	}
	return c.bw.Flush()
}

func encodeReply(w *bufio.Writer, reply any) error {
	switch x := reply.(type) {
	case nil:
		_, err := w.WriteString("$-1\r\n")
		return err
	case error:
		_, err := w.WriteString("-" + strings.ReplaceAll(x.Error(), "\r\n", " ") + "\r\n")
		return err
	case string:
		_, err := w.WriteString("+" + x + "\r\n")
		return err
	case bulkReply:
		if !x.ok {
			_, err := w.WriteString("$-1\r\n")
			return err
		}
		return writeBulk(w, x.value)
	case int:
		_, err := w.WriteString(":" + strconv.Itoa(x) + "\r\n")
		return err
	case int64:
		_, err := w.WriteString(":" + strconv.FormatInt(x, 10) + "\r\n")
		return err
	case intReply:
		_, err := w.WriteString(":" + strconv.FormatInt(x.value, 10) + "\r\n")
		return err
	case []string:
		return writeArrayBulk(w, x)
	case arrayReply:
		if _, err := w.WriteString("*" + strconv.Itoa(len(x.items)) + "\r\n"); err != nil {
			return err
		}
		for _, item := range x.items {
			if err := encodeReply(w, item); err != nil {
				return err
			}
		}
		return nil
	case []any:
		if _, err := w.WriteString("*" + strconv.Itoa(len(x)) + "\r\n"); err != nil {
			return err
		}
		for _, item := range x {
			if err := encodeReply(w, item); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("unsupported reply %T", reply)
	}
}

func readRESPCommand(br *bufio.Reader) ([]string, error) {
	line, err := br.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if line == "" {
		return nil, errors.New("empty command")
	}
	if line[0] != '*' {
		return strings.Fields(line), nil
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil || n < 0 {
		return nil, fmt.Errorf("bad array length %q", line)
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		hdr, err := br.ReadString('\n')
		if err != nil {
			return nil, err
		}
		hdr = strings.TrimRight(hdr, "\r\n")
		if len(hdr) == 0 || hdr[0] != '$' {
			return nil, fmt.Errorf("expected bulk header, got %q", hdr)
		}
		l, err := strconv.Atoi(hdr[1:])
		if err != nil {
			return nil, err
		}
		buf := make([]byte, l+2)
		if _, err := io.ReadFull(br, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:l]))
	}
	return args, nil
}

func (c *fakeConn) serve() {
	defer func() {
		_ = c.nc.Close()
		c.srv.mu.Lock()
		delete(c.srv.conns, c)
		for ch := range c.subs {
			if set := c.srv.channels[ch]; set != nil {
				delete(set, c)
			}
		}
		c.srv.mu.Unlock()
	}()

	for {
		args, err := readRESPCommand(c.br)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		reply, closeConn, async := c.srv.handle(c, args)
		if reply != nil || closeConn {
			if reply != nil && reply != noReply {
				if err := writeAnyRESP(c, reply); err != nil {
					return
				}
			}
		}
		_ = async
		if closeConn {
			return
		}
	}
}

var noReply = &struct{}{}

var (
	errWrongType  = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")
	errAuth       = errors.New("WRONGPASS invalid username-password pair")
	errNoSentinel = errors.New("ERR no such master with that name")
)

func (s *fakeRedis) handle(c *fakeConn, args []string) (reply any, closeConn bool, async any) {
	cmd := strings.ToUpper(args[0])
	now := time.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cleanupLocked(now)

	if s.cluster != nil {
		if reply, handled := s.cluster.intercept(c, s, cmd, args); handled {
			return reply, false, nil
		}
	}

	switch cmd {
	case "PING":
		if len(args) > 1 {
			return bulkReply{value: args[1], ok: true}, false, nil
		}
		return "PONG", false, nil
	case "AUTH":
		if s.requiredPass == "" && s.requiredUser == "" {
			return "OK", false, nil
		}
		if len(args) == 2 {
			if args[1] == s.requiredPass && s.requiredUser == "" {
				return "OK", false, nil
			}
			return errAuth, false, nil
		}
		if len(args) >= 3 && args[1] == s.requiredUser && args[2] == s.requiredPass {
			return "OK", false, nil
		}
		return errAuth, false, nil
	case "SELECT", "CLIENT", "QUIT":
		if cmd == "QUIT" {
			return "OK", true, nil
		}
		return "OK", false, nil
	case "SENTINEL":
		if len(args) >= 3 && strings.EqualFold(args[1], "get-master-addr-by-name") {
			if s.sentinelAddr == "" || (s.sentinelName != "" && args[2] != s.sentinelName) {
				return errNoSentinel, false, nil
			}
			host, port, err := net.SplitHostPort(s.sentinelAddr)
			if err != nil {
				return arrayReply{items: []any{bulkReply{value: s.sentinelAddr, ok: true}, bulkReply{value: "", ok: false}}}, false, nil
			}
			return arrayReply{items: []any{
				bulkReply{value: host, ok: true},
				bulkReply{value: port, ok: true},
			}}, false, nil
		}
		return errors.New("ERR unknown sentinel subcommand"), false, nil
	case "SET":
		if len(args) < 3 {
			return errors.New("ERR wrong number of arguments for 'set' command"), false, nil
		}
		key, val := args[1], args[2]
		nx, xx := false, false
		var ttl time.Duration
		for i := 3; i < len(args); i++ {
			switch strings.ToUpper(args[i]) {
			case "NX":
				nx = true
			case "XX":
				xx = true
			case "EX":
				if i+1 >= len(args) {
					return errors.New("ERR syntax error"), false, nil
				}
				sec, _ := strconv.Atoi(args[i+1])
				ttl = time.Duration(sec) * time.Second
				i++
			case "PX":
				if i+1 >= len(args) {
					return errors.New("ERR syntax error"), false, nil
				}
				ms, _ := strconv.Atoi(args[i+1])
				ttl = time.Duration(ms) * time.Millisecond
				i++
			default:
				return errors.New("ERR syntax error"), false, nil
			}
		}
		exists := s.existsLocked(key, now)
		if (nx && exists) || (xx && !exists) {
			return bulkReply{ok: false}, false, nil
		}
		delete(s.hashes, key)
		delete(s.lists, key)
		s.strings[key] = fakeString{value: val}
		if ttl > 0 {
			s.expires[key] = now.Add(ttl)
		} else {
			delete(s.expires, key)
		}
		return "OK", false, nil
	case "GET":
		if len(args) < 2 {
			return errors.New("ERR wrong number of arguments"), false, nil
		}
		key := args[1]
		if !s.existsLocked(key, now) {
			return bulkReply{ok: false}, false, nil
		}
		if v, ok := s.strings[key]; ok {
			return bulkReply{value: v.value, ok: true}, false, nil
		}
		return errWrongType, false, nil
	case "DEL":
		n := 0
		for _, key := range args[1:] {
			if s.existsLocked(key, now) {
				delete(s.strings, key)
				delete(s.hashes, key)
				delete(s.lists, key)
				delete(s.expires, key)
				n++
			}
		}
		return int64(n), false, nil
	case "EXISTS":
		n := 0
		for _, key := range args[1:] {
			if s.existsLocked(key, now) {
				n++
			}
		}
		return int64(n), false, nil
	case "PEXPIRE", "EXPIRE":
		if len(args) < 3 {
			return errors.New("ERR wrong number of arguments"), false, nil
		}
		key := args[1]
		if !s.existsLocked(key, now) {
			return int64(0), false, nil
		}
		n, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil {
			return errors.New("ERR value is not an integer"), false, nil
		}
		ttl := time.Duration(n) * time.Millisecond
		if cmd == "EXPIRE" {
			ttl = time.Duration(n) * time.Second
		}
		s.expires[key] = now.Add(ttl)
		return int64(1), false, nil
	case "PTTL", "TTL":
		key := args[1]
		if !s.existsLocked(key, now) {
			return int64(-2), false, nil
		}
		exp, ok := s.expires[key]
		if !ok {
			return int64(-1), false, nil
		}
		ms := exp.Sub(now).Milliseconds()
		if cmd == "TTL" {
			return int64(exp.Sub(now).Seconds()), false, nil
		}
		return ms, false, nil
	case "INCR":
		key := args[1]
		var cur int64
		if s.existsLocked(key, now) {
			if v, ok := s.strings[key]; ok {
				cur, _ = strconv.ParseInt(v.value, 10, 64)
			} else {
				return errWrongType, false, nil
			}
		}
		cur++
		s.strings[key] = fakeString{value: strconv.FormatInt(cur, 10)}
		return cur, false, nil
	case "HSET":
		if len(args) < 4 || (len(args)-2)%2 != 0 {
			return errors.New("ERR wrong number of arguments"), false, nil
		}
		key := args[1]
		if s.existsLocked(key, now) {
			if _, ok := s.hashes[key]; !ok {
				return errWrongType, false, nil
			}
		} else {
			s.hashes[key] = make(map[string]string)
		}
		h := s.hashes[key]
		added := 0
		for i := 2; i+1 < len(args); i += 2 {
			if _, exists := h[args[i]]; !exists {
				added++
			}
			h[args[i]] = args[i+1]
		}
		return int64(added), false, nil
	case "HGET":
		key, field := args[1], args[2]
		if !s.existsLocked(key, now) {
			return bulkReply{ok: false}, false, nil
		}
		h, ok := s.hashes[key]
		if !ok {
			return errWrongType, false, nil
		}
		v, ok := h[field]
		return bulkReply{value: v, ok: ok}, false, nil
	case "HGETALL":
		key := args[1]
		if !s.existsLocked(key, now) {
			return []string{}, false, nil
		}
		h, ok := s.hashes[key]
		if !ok {
			return errWrongType, false, nil
		}
		items := make([]string, 0, len(h)*2)
		for f, v := range h {
			items = append(items, f, v)
		}
		return items, false, nil
	case "HDEL":
		key := args[1]
		if !s.existsLocked(key, now) {
			return int64(0), false, nil
		}
		h, ok := s.hashes[key]
		if !ok {
			return errWrongType, false, nil
		}
		var n int64
		for _, f := range args[2:] {
			if _, exists := h[f]; exists {
				delete(h, f)
				n++
			}
		}
		if len(h) == 0 {
			delete(s.hashes, key)
			delete(s.expires, key)
		}
		return n, false, nil
	case "HLEN":
		key := args[1]
		if !s.existsLocked(key, now) {
			return int64(0), false, nil
		}
		h, ok := s.hashes[key]
		if !ok {
			return errWrongType, false, nil
		}
		return int64(len(h)), false, nil
	case "HKEYS":
		key := args[1]
		h, ok := s.hashes[key]
		if !ok {
			return []string{}, false, nil
		}
		items := make([]string, 0, len(h))
		for f := range h {
			items = append(items, f)
		}
		return items, false, nil
	case "RPUSH", "LPUSH":
		if len(args) < 2 {
			return errors.New("ERR wrong number of arguments"), false, nil
		}
		key := args[1]
		if s.existsLocked(key, now) {
			if _, ok := s.lists[key]; !ok {
				return errWrongType, false, nil
			}
		}
		vals := args[2:]
		list := s.lists[key]
		if cmd == "RPUSH" {
			list = append(list, vals...)
		} else {
			rev := make([]string, 0, len(vals)+len(list))
			for i := len(vals) - 1; i >= 0; i-- {
				rev = append(rev, vals[i])
			}
			list = append(rev, list...)
		}
		s.lists[key] = list
		return int64(len(list)), false, nil
	case "LRANGE":
		key := args[1]
		start, _ := strconv.Atoi(args[2])
		stop, _ := strconv.Atoi(args[3])
		list := s.lists[key]
		if len(list) == 0 {
			return []string{}, false, nil
		}
		if start < 0 {
			start = len(list) + start
		}
		if stop < 0 {
			stop = len(list) + stop
		}
		if start < 0 {
			start = 0
		}
		if stop >= len(list) {
			stop = len(list) - 1
		}
		if start > stop || start >= len(list) {
			return []string{}, false, nil
		}
		out := append([]string(nil), list[start:stop+1]...)
		return out, false, nil
	case "LLEN":
		key := args[1]
		if !s.existsLocked(key, now) {
			return int64(0), false, nil
		}
		list, ok := s.lists[key]
		if !ok {
			return errWrongType, false, nil
		}
		return int64(len(list)), false, nil
	case "LINDEX":
		key := args[1]
		idx, _ := strconv.Atoi(args[2])
		list, ok := s.lists[key]
		if !ok || len(list) == 0 {
			return bulkReply{ok: false}, false, nil
		}
		if idx < 0 {
			idx = len(list) + idx
		}
		if idx < 0 || idx >= len(list) {
			return bulkReply{ok: false}, false, nil
		}
		return bulkReply{value: list[idx], ok: true}, false, nil
	case "LREM":
		key := args[1]
		count, _ := strconv.Atoi(args[2])
		val := args[3]
		list, ok := s.lists[key]
		if !ok {
			return int64(0), false, nil
		}
		removed := 0
		if count == 0 {
			newList := make([]string, 0, len(list))
			for _, item := range list {
				if item == val {
					removed++
					continue
				}
				newList = append(newList, item)
			}
			list = newList
		} else if count > 0 {
			newList := make([]string, 0, len(list))
			for _, item := range list {
				if item == val && removed < count {
					removed++
					continue
				}
				newList = append(newList, item)
			}
			list = newList
		} else {
			limit := -count
			newList := make([]string, len(list))
			copy(newList, list)
			for i := len(newList) - 1; i >= 0 && removed < limit; i-- {
				if newList[i] == val {
					newList = append(newList[:i], newList[i+1:]...)
					removed++
				}
			}
			list = newList
		}
		if len(list) == 0 {
			delete(s.lists, key)
			delete(s.expires, key)
		} else {
			s.lists[key] = list
		}
		return int64(removed), false, nil
	case "KEYS":
		pattern := "*"
		if len(args) > 1 {
			pattern = args[1]
		}
		return s.matchingKeysLocked(pattern, now), false, nil
	case "SCAN":
		pattern := "*"
		for i := 1; i+1 < len(args); i++ {
			if strings.EqualFold(args[i], "MATCH") {
				pattern = args[i+1]
			}
		}
		keys := s.matchingKeysLocked(pattern, now)
		return arrayReply{items: []any{
			bulkReply{value: "0", ok: true},
			arrayReply{items: stringItems(keys)},
		}}, false, nil
	case "INFO":
		return bulkReply{value: s.infoText, ok: true}, false, nil
	case "PUBLISH":
		if len(args) < 3 {
			return errors.New("ERR wrong number of arguments"), false, nil
		}
		ch, payload := args[1], args[2]
		s.publishCount++
		set := s.channels[ch]
		subs := make([]*fakeConn, 0, len(set))
		for sc := range set {
			subs = append(subs, sc)
		}
		for _, sc := range subs {
			msg := arrayReply{items: []any{
				bulkReply{value: "message", ok: true},
				bulkReply{value: ch, ok: true},
				bulkReply{value: payload, ok: true},
			}}
			go func(conn *fakeConn) { _ = writeAnyRESP(conn, msg) }(sc)
		}
		return int64(len(subs)), false, nil
	case "SUBSCRIBE":
		if len(args) < 2 {
			return errors.New("ERR wrong number of arguments"), false, nil
		}
		count := 0
		for _, ch := range args[1:] {
			c.subs[ch] = struct{}{}
			if s.channels[ch] == nil {
				s.channels[ch] = make(map[*fakeConn]struct{})
			}
			s.channels[ch][c] = struct{}{}
			count++
			confirm := arrayReply{items: []any{
				bulkReply{value: "subscribe", ok: true},
				bulkReply{value: ch, ok: true},
				intReply{value: int64(len(c.subs))},
			}}
			if err := writeAnyRESP(c, confirm); err != nil {
				return nil, true, nil
			}
		}
		_ = count
		// SUBSCRIBE 的确认已经在上面逐条写出, 这里不再回复。
		return noReply, false, nil
	case "UNSUBSCRIBE":
		for _, ch := range args[1:] {
			delete(c.subs, ch)
			if set := s.channels[ch]; set != nil {
				delete(set, c)
			}
		}
		return noReply, false, nil
	default:
		return errors.New("ERR unknown command '" + cmd + "'"), false, nil
	}
}

func stringItems(keys []string) []any {
	out := make([]any, len(keys))
	for i, k := range keys {
		out[i] = bulkReply{value: k, ok: true}
	}
	return out
}

func (s *fakeRedis) matchingKeysLocked(pattern string, now time.Time) []string {
	seen := make(map[string]struct{})
	for k := range s.strings {
		seen[k] = struct{}{}
	}
	for k := range s.hashes {
		seen[k] = struct{}{}
	}
	for k := range s.lists {
		seen[k] = struct{}{}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		if !s.existsLocked(k, now) {
			continue
		}
		if matchGlob(pattern, k) {
			out = append(out, k)
		}
	}
	return out
}

// matchGlob implements Redis-style glob matching for the patterns used in tests.
func matchGlob(pattern, s string) bool {
	if pattern == "*" {
		return true
	}
	// 递归回溯实现 * 与 ?。
	var match func(pi, si int) bool
	match = func(pi, si int) bool {
		for pi < len(pattern) {
			switch pattern[pi] {
			case '*':
				for pi < len(pattern) && pattern[pi] == '*' {
					pi++
				}
				if pi == len(pattern) {
					return true
				}
				for k := si; k <= len(s); k++ {
					if match(pi, k) {
						return true
					}
				}
				return false
			case '?':
				if si >= len(s) {
					return false
				}
				pi++
				si++
			default:
				if si >= len(s) || pattern[pi] != s[si] {
					return false
				}
				pi++
				si++
			}
		}
		return si == len(s)
	}
	return match(0, 0)
}
