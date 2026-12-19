package haredis

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Client 是一个支持连接池、Sentinel 主库发现和 Pub/Sub 的最小 Redis 客户端。
// 所有方法都是并发安全的。
type Client struct {
	opts Options

	mu     sync.Mutex
	idle   []*conn
	closed bool

	masterMu   sync.Mutex
	masterAddr string

	clusterMu sync.Mutex
	cluster   *clusterTopology
	clusterRR uint64

	subsMu sync.Mutex
	subs   map[*Subscription]struct{}

	closeOnce sync.Once
}

type conn struct {
	addr string
	raw  net.Conn
	br   *bufio.Reader
	bw   *bufio.Writer
}

func (c *conn) close() {
	if c == nil || c.raw == nil {
		return
	}
	_ = c.raw.Close()
}

// New 创建客户端。实际连接在第一次命令时建立, 这样 New 不会阻塞也会把
// 连接错误延迟到 Ping/第一个命令时暴露。
func New(opts Options) *Client {
	return &Client{
		opts: opts.withDefaults(),
		subs: make(map[*Subscription]struct{}),
	}
}

// Options 返回规范化后的配置副本。
func (c *Client) Options() Options { return c.opts }

// Describe 返回后端描述。
func (c *Client) Describe() string { return c.opts.Describe() }

// Closed 报告客户端是否已关闭。
func (c *Client) Closed() bool {
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	return closed
}

// Close 关闭所有空闲连接和订阅。可重复调用。
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		idle := c.idle
		c.idle = nil
		c.mu.Unlock()
		for _, cn := range idle {
			cn.close()
		}

		c.subsMu.Lock()
		subs := make([]*Subscription, 0, len(c.subs))
		for s := range c.subs {
			subs = append(subs, s)
		}
		c.subsMu.Unlock()
		for _, s := range subs {
			s.Close()
		}
	})
	return nil
}

// ---------------------------------------------------------------------------
// 连接建立 / 池
// ---------------------------------------------------------------------------

func (c *Client) resolveMaster(ctx context.Context) (string, error) {
	if c.opts.UseCluster {
		// 集群模式下 Pub/Sub 等无 key 操作用任意主节点即可 (普通 Pub/Sub 在集群内广播)。
		if topo, err := c.clusterTopology(ctx, false); err == nil && len(topo.masters) > 0 {
			return topo.masters[0], nil
		}
		if len(c.opts.ClusterAddrs) > 0 {
			return c.opts.ClusterAddrs[0], nil
		}
		return "", errors.New("haredis: no cluster seed addresses configured")
	}
	if !c.opts.UseSentinel {
		return c.opts.Addr, nil
	}

	c.masterMu.Lock()
	if c.masterAddr != "" {
		addr := c.masterAddr
		c.masterMu.Unlock()
		return addr, nil
	}
	c.masterMu.Unlock()

	if c.opts.MasterName == "" || len(c.opts.SentinelAddrs) == 0 {
		return "", fmt.Errorf("haredis: invalid sentinel config (master=%q addrs=%v)", c.opts.MasterName, c.opts.SentinelAddrs)
	}

	var errs []string
	for _, sentinelAddr := range c.opts.SentinelAddrs {
		addr, err := c.querySentinelMaster(ctx, sentinelAddr)
		if err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", sentinelAddr, err))
			continue
		}
		c.masterMu.Lock()
		c.masterAddr = addr
		c.masterMu.Unlock()
		return addr, nil
	}
	return "", fmt.Errorf("haredis: resolve sentinel master %q failed: %s", c.opts.MasterName, strings.Join(errs, "; "))
}

func (c *Client) querySentinelMaster(ctx context.Context, sentinelAddr string) (string, error) {
	cn, err := c.dial(ctx, sentinelAddr, true, true)
	if err != nil {
		return "", err
	}
	defer cn.close()

	reply, err := c.execOnConn(ctx, cn, []any{"SENTINEL", "get-master-addr-by-name", c.opts.MasterName})
	if err != nil {
		return "", err
	}
	arr, ok := reply.([]any)
	if !ok || len(arr) < 2 {
		return "", fmt.Errorf("unexpected sentinel reply %T", reply)
	}
	host, _ := arr[0].(string)
	port, _ := arr[1].(string)
	if host == "" || port == "" {
		return "", fmt.Errorf("empty sentinel master address")
	}
	return net.JoinHostPort(host, port), nil
}

func (c *Client) invalidateMaster() {
	if c.opts.UseSentinel {
		c.masterMu.Lock()
		c.masterAddr = ""
		c.masterMu.Unlock()
	}
	// 关闭所有空闲连接, 防止继续复用指向旧主库/已断开服务端的连接。
	c.mu.Lock()
	idle := c.idle
	c.idle = nil
	c.mu.Unlock()
	for _, cn := range idle {
		cn.close()
	}
}

func (c *Client) dialMaster(ctx context.Context, forSubscription bool) (*conn, error) {
	addr, err := c.resolveMaster(ctx)
	if err != nil {
		return nil, err
	}
	cn, err := c.dial(ctx, addr, false, forSubscription)
	if err != nil && c.opts.UseSentinel {
		// 主库可能刚发生故障转移, 清掉缓存重新查询一次。
		c.invalidateMaster()
		addr, rerr := c.resolveMaster(ctx)
		if rerr != nil {
			return nil, fmt.Errorf("%w (re-resolve: %v)", err, rerr)
		}
		cn, err = c.dial(ctx, addr, false, forSubscription)
	}
	if err != nil {
		return nil, err
	}
	return cn, nil
}

func hostPort(addr string) (host, port string) {
	h, p, err := net.SplitHostPort(addr)
	if err == nil {
		return h, p
	}
	return addr, ""
}

func (c *Client) dial(ctx context.Context, addr string, sentinel bool, forSubscription bool) (*conn, error) {
	if c.Closed() {
		return nil, ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}
	dialer := &net.Dialer{Timeout: c.opts.DialTimeout}
	raw, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}

	if c.opts.TLS {
		host, _ := hostPort(addr)
		tlsConn := tls.Client(raw, &tls.Config{
			InsecureSkipVerify: c.opts.TLSSkipVerify,
			ServerName:         host,
			MinVersion:         tls.VersionTLS12,
		})
		hsCtx := ctx
		var cancel context.CancelFunc
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			hsCtx, cancel = context.WithTimeout(ctx, c.opts.DialTimeout)
			defer cancel()
		}
		if err = tlsConn.HandshakeContext(hsCtx); err != nil {
			_ = raw.Close()
			return nil, fmt.Errorf("redis tls handshake: %w", err)
		}
		raw = tlsConn
	}

	cn := &conn{addr: addr, raw: raw, br: bufio.NewReaderSize(raw, 32*1024), bw: bufio.NewWriterSize(raw, 32*1024)}

	// 握手阶段给一个统一的超时, 避免 AUTH/SELECT 卡住。
	deadline := time.Now().Add(c.opts.DialTimeout)
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = raw.SetDeadline(deadline)

	user, pass := c.opts.User, c.opts.Pass
	if sentinel {
		user, pass = c.opts.SentinelUser, c.opts.SentinelPass
	}
	if pass != "" || user != "" {
		args := []any{"AUTH"}
		if user != "" {
			args = append(args, user, pass)
		} else {
			args = append(args, pass)
		}
		if _, err = c.execOnConn(ctx, cn, args); err != nil {
			cn.close()
			return nil, fmt.Errorf("redis auth: %w", err)
		}
	}

	if !sentinel && !c.opts.UseCluster && c.opts.DB != 0 {
		if _, err = c.execOnConn(ctx, cn, []any{"SELECT", c.opts.DB}); err != nil {
			cn.close()
			return nil, fmt.Errorf("redis select db %d: %w", c.opts.DB, err)
		}
	}

	// 清掉握手 deadline; 后续每条命令会单独设置读写 deadline。
	_ = raw.SetDeadline(time.Time{})
	return cn, nil
}

func (c *Client) acquire(ctx context.Context) (*conn, error) {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, ErrClosed
	}
	if n := len(c.idle); n > 0 {
		cn := c.idle[n-1]
		c.idle = c.idle[:n-1]
		c.mu.Unlock()
		return cn, nil
	}
	c.mu.Unlock()
	return c.dialMaster(ctx, false)
}

func (c *Client) putIdle(cn *conn) {
	if cn == nil {
		return
	}
	c.mu.Lock()
	if c.closed || len(c.idle) >= c.opts.PoolSize {
		c.mu.Unlock()
		cn.close()
		return
	}
	c.idle = append(c.idle, cn)
	c.mu.Unlock()
}

// ---------------------------------------------------------------------------
// 协议读写
// ---------------------------------------------------------------------------

func argBytes(v any) []byte {
	switch x := v.(type) {
	case nil:
		return []byte{}
	case string:
		return []byte(x)
	case []byte:
		return x
	case int:
		return []byte(strconv.Itoa(x))
	case int64:
		return []byte(strconv.FormatInt(x, 10))
	case uint64:
		return []byte(strconv.FormatUint(x, 10))
	case bool:
		if x {
			return []byte("1")
		}
		return []byte("0")
	case time.Duration:
		return []byte(strconv.FormatInt(x.Milliseconds(), 10))
	default:
		return []byte(fmt.Sprint(x))
	}
}

func writeCommand(bw *bufio.Writer, args []any) error {
	if len(args) == 0 {
		return fmt.Errorf("haredis: empty command")
	}
	if _, err := bw.WriteString("*" + strconv.Itoa(len(args)) + "\r\n"); err != nil {
		return err
	}
	for _, a := range args {
		b := argBytes(a)
		if _, err := bw.WriteString("$" + strconv.Itoa(len(b)) + "\r\n"); err != nil {
			return err
		}
		if _, err := bw.Write(b); err != nil {
			return err
		}
		if _, err := bw.WriteString("\r\n"); err != nil {
			return err
		}
	}
	return bw.Flush()
}

func readReply(br *bufio.Reader) (any, error) {
	line, err := readLine(br)
	if err != nil {
		return nil, err
	}
	if len(line) == 0 {
		return nil, fmt.Errorf("haredis: empty reply line")
	}
	prefix := line[0]
	body := line[1:]
	switch prefix {
	case '+':
		return body, nil
	case '-':
		return nil, &ServerError{Msg: body}
	case ':':
		n, err := strconv.ParseInt(body, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("haredis: bad integer %q: %w", body, err)
		}
		return n, nil
	case '$':
		n, err := strconv.Atoi(body)
		if err != nil {
			return nil, fmt.Errorf("haredis: bad bulk length %q: %w", body, err)
		}
		if n == -1 {
			return nil, nil
		}
		if n < 0 {
			return nil, fmt.Errorf("haredis: invalid bulk length %d", n)
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(br, buf); err != nil {
			return nil, err
		}
		if buf[n] != '\r' || buf[n+1] != '\n' {
			return nil, fmt.Errorf("haredis: bad bulk terminator")
		}
		return string(buf[:n]), nil
	case '*':
		n, err := strconv.Atoi(body)
		if err != nil {
			return nil, fmt.Errorf("haredis: bad array length %q: %w", body, err)
		}
		if n == -1 {
			return nil, nil
		}
		if n < 0 {
			return nil, fmt.Errorf("haredis: invalid array length %d", n)
		}
		arr := make([]any, n)
		for i := 0; i < n; i++ {
			v, err := readReply(br)
			if err != nil {
				return nil, err
			}
			arr[i] = v
		}
		return arr, nil
	default:
		return nil, fmt.Errorf("haredis: unknown RESP prefix %q", string(prefix))
	}
}

func readLine(br *bufio.Reader) (string, error) {
	line, err := br.ReadString('\n')
	if err != nil {
		return "", err
	}
	line = strings.TrimSuffix(line, "\n")
	line = strings.TrimSuffix(line, "\r")
	return line, nil
}

func deadlineFor(ctx context.Context, timeout time.Duration) time.Time {
	d := time.Now().Add(timeout)
	if ctx != nil {
		if cd, ok := ctx.Deadline(); ok && cd.Before(d) {
			d = cd
		}
	}
	return d
}

func (c *Client) execOnConn(ctx context.Context, cn *conn, args []any) (any, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	_ = cn.raw.SetWriteDeadline(deadlineFor(ctx, c.opts.WriteTimeout))
	if err := writeCommand(cn.bw, args); err != nil {
		return nil, err
	}
	_ = cn.raw.SetReadDeadline(deadlineFor(ctx, c.opts.ReadTimeout))
	reply, err := readReply(cn.br)
	_ = cn.raw.SetDeadline(time.Time{})
	return reply, err
}

func isNetError(err error) bool {
	if err == nil {
		return false
	}
	var se *ServerError
	if errors.As(err, &se) {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var ne net.Error
	if errors.As(err, &ne) {
		return true
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed)
}

// do 执行一条命令, 对网络错误/主从切换错误自动重试一次并重新发现主库。
func (c *Client) do(ctx context.Context, args ...any) (any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if c.opts.UseCluster {
		return c.doCluster(ctx, args...)
	}
	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		cn, err := c.acquire(ctx)
		if err != nil {
			lastErr = err
			if attempt == 0 && c.opts.UseSentinel {
				c.invalidateMaster()
				continue
			}
			return nil, err
		}
		reply, err := c.execOnConn(ctx, cn, args)
		if err == nil {
			c.putIdle(cn)
			return reply, nil
		}

		var se *ServerError
		if errors.As(err, &se) {
			if se.IsRetryable() && attempt == 0 {
				cn.close()
				c.invalidateMaster()
				lastErr = err
				continue
			}
			c.putIdle(cn)
			return nil, err
		}

		cn.close()
		lastErr = err
		if !isNetError(err) {
			return nil, err
		}
		if attempt == 0 {
			c.invalidateMaster()
			continue
		}
	}
	return nil, lastErr
}

// Do 执行任意 RESP 命令 (参数会转成字符串)。返回解析后的 string / int64 / []any / nil。
func (c *Client) Do(ctx context.Context, args ...any) (any, error) {
	return c.do(ctx, args...)
}

// ---------------------------------------------------------------------------
// 常用命令封装
// ---------------------------------------------------------------------------

func replyString(v any) (string, bool) {
	if v == nil {
		return "", false
	}
	switch x := v.(type) {
	case string:
		return x, true
	case []byte:
		return string(x), true
	case int64:
		return strconv.FormatInt(x, 10), true
	default:
		return fmt.Sprint(x), true
	}
}

func replyInt(v any) (int64, error) {
	switch x := v.(type) {
	case int64:
		return x, nil
	case int:
		return int64(x), nil
	case string:
		return strconv.ParseInt(x, 10, 64)
	case nil:
		return 0, nil
	default:
		return 0, fmt.Errorf("haredis: expected integer reply, got %T", v)
	}
}

func replyStrings(v any) ([]string, error) {
	if v == nil {
		return []string{}, nil
	}
	arr, ok := v.([]any)
	if !ok {
		return nil, fmt.Errorf("haredis: expected array reply, got %T", v)
	}
	out := make([]string, 0, len(arr))
	for _, item := range arr {
		s, ok := replyString(item)
		if !ok {
			if bs, ok := item.([]any); ok {
				_ = bs
			}
			out = append(out, "")
			continue
		}
		out = append(out, s)
	}
	return out, nil
}

// Ping 检查 Redis 可用性。
func (c *Client) Ping(ctx context.Context) error {
	reply, err := c.do(ctx, "PING")
	if err != nil {
		return err
	}
	if s, ok := replyString(reply); ok && strings.EqualFold(s, "PONG") {
		return nil
	}
	return fmt.Errorf("haredis: unexpected PING reply %v", reply)
}

// Get 返回 key 的值; 不存在时 ok=false。
func (c *Client) Get(ctx context.Context, key string) (string, bool, error) {
	reply, err := c.do(ctx, "GET", key)
	if err != nil {
		return "", false, err
	}
	s, ok := replyString(reply)
	return s, ok, nil
}

func ttlMillis(ttl time.Duration) int64 {
	ms := ttl.Milliseconds()
	if ms < 1 && ttl > 0 {
		ms = 1
	}
	return ms
}

// Set 设置 key。ttl > 0 时使用 PX。
func (c *Client) Set(ctx context.Context, key, value string, ttl time.Duration) error {
	args := []any{"SET", key, value}
	if ttl > 0 {
		args = append(args, "PX", ttlMillis(ttl))
	}
	_, err := c.do(ctx, args...)
	return err
}

// SetNX 仅当 key 不存在时设置, 返回是否设置成功。
func (c *Client) SetNX(ctx context.Context, key, value string, ttl time.Duration) (bool, error) {
	args := []any{"SET", key, value, "NX"}
	if ttl > 0 {
		args = append(args, "PX", ttlMillis(ttl))
	}
	reply, err := c.do(ctx, args...)
	if err != nil {
		return false, err
	}
	if reply == nil {
		return false, nil
	}
	s, _ := replyString(reply)
	return strings.EqualFold(s, "OK"), nil
}

// Del 删除一个或多个 key, 返回删除数量。
func (c *Client) Del(ctx context.Context, keys ...string) (int64, error) {
	if len(keys) == 0 {
		return 0, nil
	}
	args := make([]any, 0, len(keys)+1)
	args = append(args, "DEL")
	for _, k := range keys {
		args = append(args, k)
	}
	reply, err := c.do(ctx, args...)
	if err != nil {
		return 0, err
	}
	return replyInt(reply)
}

// Exists 返回存在的 key 数量。
func (c *Client) Exists(ctx context.Context, keys ...string) (int64, error) {
	if len(keys) == 0 {
		return 0, nil
	}
	args := make([]any, 0, len(keys)+1)
	args = append(args, "EXISTS")
	for _, k := range keys {
		args = append(args, k)
	}
	reply, err := c.do(ctx, args...)
	if err != nil {
		return 0, err
	}
	return replyInt(reply)
}

// PExpire 设置毫秒过期, 返回是否成功设置。
func (c *Client) PExpire(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	reply, err := c.do(ctx, "PEXPIRE", key, ttlMillis(ttl))
	if err != nil {
		return false, err
	}
	n, err := replyInt(reply)
	return n == 1, err
}

// Expire 设置过期 (内部使用 PEXPIRE 以支持毫秒)。
func (c *Client) Expire(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	return c.PExpire(ctx, key, ttl)
}

// TTL 返回剩余毫秒数 (PTTL), -1 表示无过期, -2 表示 key 不存在。
func (c *Client) PTTL(ctx context.Context, key string) (int64, error) {
	reply, err := c.do(ctx, "PTTL", key)
	if err != nil {
		return 0, err
	}
	return replyInt(reply)
}

// Incr 自增并返回新值。
func (c *Client) Incr(ctx context.Context, key string) (int64, error) {
	reply, err := c.do(ctx, "INCR", key)
	if err != nil {
		return 0, err
	}
	return replyInt(reply)
}

// HSet 写入 hash 字段。
func (c *Client) HSet(ctx context.Context, key string, fields map[string]string) error {
	if len(fields) == 0 {
		return nil
	}
	args := make([]any, 0, 2+len(fields)*2)
	args = append(args, "HSET", key)
	// map 遍历顺序无关, 但为了测试/日志可重复, 简单按 key 排序代价不值得, 这里直接遍历。
	for f, v := range fields {
		args = append(args, f, v)
	}
	_, err := c.do(ctx, args...)
	return err
}

// HGet 读取 hash 字段。
func (c *Client) HGet(ctx context.Context, key, field string) (string, bool, error) {
	reply, err := c.do(ctx, "HGET", key, field)
	if err != nil {
		return "", false, err
	}
	s, ok := replyString(reply)
	return s, ok, nil
}

// HGetAll 读取整个 hash。
func (c *Client) HGetAll(ctx context.Context, key string) (map[string]string, error) {
	reply, err := c.do(ctx, "HGETALL", key)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string)
	items, err := replyStrings(reply)
	if err != nil {
		return nil, err
	}
	for i := 0; i+1 < len(items); i += 2 {
		out[items[i]] = items[i+1]
	}
	return out, nil
}

// HDel 删除 hash 字段。
func (c *Client) HDel(ctx context.Context, key string, fields ...string) (int64, error) {
	if len(fields) == 0 {
		return 0, nil
	}
	args := make([]any, 0, 2+len(fields))
	args = append(args, "HDEL", key)
	for _, f := range fields {
		args = append(args, f)
	}
	reply, err := c.do(ctx, args...)
	if err != nil {
		return 0, err
	}
	return replyInt(reply)
}

// HLen 返回 hash 字段数量。
func (c *Client) HLen(ctx context.Context, key string) (int64, error) {
	reply, err := c.do(ctx, "HLEN", key)
	if err != nil {
		return 0, err
	}
	return replyInt(reply)
}

// RPush 向 list 尾部追加元素。
func (c *Client) RPush(ctx context.Context, key string, values ...string) (int64, error) {
	if len(values) == 0 {
		return 0, nil
	}
	args := make([]any, 0, 2+len(values))
	args = append(args, "RPUSH", key)
	for _, v := range values {
		args = append(args, v)
	}
	reply, err := c.do(ctx, args...)
	if err != nil {
		return 0, err
	}
	return replyInt(reply)
}

// LRange 读取 list 区间。
func (c *Client) LRange(ctx context.Context, key string, start, stop int64) ([]string, error) {
	reply, err := c.do(ctx, "LRANGE", key, start, stop)
	if err != nil {
		return nil, err
	}
	return replyStrings(reply)
}

// LLen 返回 list 长度。
func (c *Client) LLen(ctx context.Context, key string) (int64, error) {
	reply, err := c.do(ctx, "LLEN", key)
	if err != nil {
		return 0, err
	}
	return replyInt(reply)
}

// LIndex 读取 list 指定下标。
func (c *Client) LIndex(ctx context.Context, key string, index int64) (string, bool, error) {
	reply, err := c.do(ctx, "LINDEX", key, index)
	if err != nil {
		return "", false, err
	}
	s, ok := replyString(reply)
	return s, ok, nil
}

// LRem 从 list 中删除 count 个 value。
func (c *Client) LRem(ctx context.Context, key string, count int64, value string) (int64, error) {
	reply, err := c.do(ctx, "LREM", key, count, value)
	if err != nil {
		return 0, err
	}
	return replyInt(reply)
}

// Publish 向频道发布消息, 返回接收者数量。
func (c *Client) Publish(ctx context.Context, channel, payload string) (int64, error) {
	reply, err := c.do(ctx, "PUBLISH", channel, payload)
	if err != nil {
		return 0, err
	}
	return replyInt(reply)
}

// Info 返回 INFO 文本。
func (c *Client) Info(ctx context.Context, section string) (string, error) {
	if c.opts.UseCluster {
		return c.clusterInfo(ctx, section)
	}
	var reply any
	var err error
	if section == "" {
		reply, err = c.do(ctx, "INFO")
	} else {
		reply, err = c.do(ctx, "INFO", section)
	}
	if err != nil {
		return "", err
	}
	s, ok := replyString(reply)
	if !ok {
		return "", fmt.Errorf("haredis: unexpected INFO reply %T", reply)
	}
	return s, nil
}

// ScanKeys 用 SCAN 遍历匹配 pattern 的所有 key; 若服务端不支持 SCAN 则回退到 KEYS。
func (c *Client) ScanKeys(ctx context.Context, pattern string) ([]string, error) {
	if pattern == "" {
		pattern = "*"
	}
	if c.opts.UseCluster {
		return c.clusterScanKeys(ctx, pattern)
	}
	seen := make(map[string]struct{})
	cursor := "0"
	for {
		reply, err := c.do(ctx, "SCAN", cursor, "MATCH", pattern, "COUNT", 500)
		if err != nil {
			var se *ServerError
			if errors.As(err, &se) && strings.Contains(strings.ToLower(se.Msg), "unknown command") {
				return c.keysFallback(ctx, pattern)
			}
			return nil, err
		}
		arr, ok := reply.([]any)
		if !ok || len(arr) != 2 {
			return nil, fmt.Errorf("haredis: unexpected SCAN reply %T", reply)
		}
		cursor, _ = replyString(arr[0])
		keys, err := replyStrings(arr[1])
		if err != nil {
			return nil, err
		}
		for _, k := range keys {
			seen[k] = struct{}{}
		}
		if cursor == "" || cursor == "0" {
			break
		}
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	return out, nil
}

func (c *Client) keysFallback(ctx context.Context, pattern string) ([]string, error) {
	if c.opts.UseCluster {
		return c.clusterKeysFallback(ctx, pattern)
	}
	reply, err := c.do(ctx, "KEYS", pattern)
	if err != nil {
		return nil, err
	}
	return replyStrings(reply)
}

// ---------------------------------------------------------------------------
// Pub/Sub
// ---------------------------------------------------------------------------

// Message 是一条 Pub/Sub 消息。
type Message struct {
	Channel string
	Payload string
}

// Subscription 表示一个 Redis Pub/Sub 订阅, 断线后会自动重连并重新订阅。
type Subscription struct {
	client   *Client
	channels []string

	msgs chan Message
	done chan struct{}

	closeOnce sync.Once
	wg        sync.WaitGroup

	mu   sync.Mutex
	conn *conn
}

// Messages 返回消息接收通道。Close 后通道会被关闭。
func (s *Subscription) Messages() <-chan Message { return s.msgs }

// Close 关闭订阅并回收后台读取 goroutine。
func (s *Subscription) Close() {
	if s == nil {
		return
	}
	s.closeOnce.Do(func() {
		close(s.done)
		s.mu.Lock()
		cn := s.conn
		s.conn = nil
		s.mu.Unlock()
		if cn != nil {
			cn.close()
		}
		s.client.subsMu.Lock()
		delete(s.client.subs, s)
		s.client.subsMu.Unlock()
		s.wg.Wait()
	})
}

func (s *Subscription) setConn(cn *conn) {
	s.mu.Lock()
	s.conn = cn
	s.mu.Unlock()
}

// Subscribe 订阅一个或多个频道。返回前会等待服务端确认订阅, 避免刚
// Subscribe 就 Publish 时消息因订阅尚未生效而丢失。
func (c *Client) Subscribe(ctx context.Context, channels ...string) (*Subscription, error) {
	if len(channels) == 0 {
		return nil, fmt.Errorf("haredis: Subscribe requires at least one channel")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if c.Closed() {
		return nil, ErrClosed
	}

	cn, err := c.dialMaster(ctx, true)
	if err != nil {
		return nil, err
	}
	if err = c.subscribeConn(ctx, cn, channels); err != nil {
		cn.close()
		return nil, err
	}

	s := &Subscription{
		client:   c,
		channels: append([]string(nil), channels...),
		msgs:     make(chan Message, 128),
		done:     make(chan struct{}),
		conn:     cn,
	}
	c.subsMu.Lock()
	if c.Closed() {
		c.subsMu.Unlock()
		cn.close()
		return nil, ErrClosed
	}
	c.subs[s] = struct{}{}
	c.subsMu.Unlock()

	s.wg.Add(1)
	go s.run(cn)
	return s, nil
}

func (c *Client) subscribeConn(ctx context.Context, cn *conn, channels []string) error {
	args := make([]any, 0, len(channels)+1)
	args = append(args, "SUBSCRIBE")
	for _, ch := range channels {
		args = append(args, ch)
	}
	// 订阅确认: 发送 SUBSCRIBE 后逐个读取 subscribe 回执。
	_ = cn.raw.SetWriteDeadline(deadlineFor(ctx, c.opts.WriteTimeout))
	if err := writeCommand(cn.bw, args); err != nil {
		return err
	}
	_ = cn.raw.SetReadDeadline(deadlineFor(ctx, c.opts.ReadTimeout))
	for i := 0; i < len(channels); i++ {
		reply, err := readReply(cn.br)
		if err != nil {
			return err
		}
		arr, ok := reply.([]any)
		if !ok || len(arr) < 1 {
			return fmt.Errorf("haredis: unexpected SUBSCRIBE reply %T", reply)
		}
		kind, _ := arr[0].(string)
		if !strings.EqualFold(kind, "subscribe") {
			return fmt.Errorf("haredis: unexpected SUBSCRIBE reply kind %q", kind)
		}
	}
	_ = cn.raw.SetReadDeadline(time.Time{})
	return nil
}

func parsePubSubMessage(reply any) (Message, bool) {
	arr, ok := reply.([]any)
	if !ok || len(arr) < 3 {
		return Message{}, false
	}
	kind, _ := arr[0].(string)
	switch strings.ToLower(kind) {
	case "message":
		if len(arr) < 3 {
			return Message{}, false
		}
		ch, _ := replyString(arr[1])
		payload, _ := replyString(arr[2])
		return Message{Channel: ch, Payload: payload}, true
	case "pmessage":
		if len(arr) < 4 {
			return Message{}, false
		}
		ch, _ := replyString(arr[2])
		payload, _ := replyString(arr[3])
		return Message{Channel: ch, Payload: payload}, true
	}
	return Message{}, false
}

func (s *Subscription) deliver(msg Message) bool {
	select {
	case <-s.done:
		return false
	case s.msgs <- msg:
		return true
	}
}

func (s *Subscription) run(cn *conn) {
	defer s.wg.Done()
	defer close(s.msgs)

	c := s.client
	backoff := 100 * time.Millisecond
	for {
		// 读取当前连接直到出错或关闭。
		for {
			_ = cn.raw.SetReadDeadline(time.Time{})
			reply, err := readReply(cn.br)
			if err != nil {
				break
			}
			if msg, ok := parsePubSubMessage(reply); ok {
				if !s.deliver(msg) {
					cn.close()
					return
				}
			}
		}

		cn.close()
		s.setConn(nil)

		select {
		case <-s.done:
			return
		default:
		}

		if c.Closed() {
			return
		}
		c.invalidateMaster()

		// 自动重连并重新订阅, 直到成功、关闭或客户端关闭。
		for {
			select {
			case <-s.done:
				return
			case <-time.After(backoff):
			}
			if c.Closed() {
				return
			}
			subscribeCtx, cancel := context.WithTimeout(context.Background(), c.opts.DialTimeout+2*c.opts.ReadTimeout)
			newConn, err := c.dialMaster(subscribeCtx, true)
			if err == nil {
				err = c.subscribeConn(subscribeCtx, newConn, s.channels)
			}
			cancel()
			if err == nil {
				s.setConn(newConn)
				cn = newConn
				backoff = 100 * time.Millisecond
				break
			}
			if newConn != nil {
				newConn.close()
			}
			if backoff < 2*time.Second {
				backoff *= 2
			}
		}
	}
}
