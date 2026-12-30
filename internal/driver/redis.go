package driver

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"time"

	"soat/internal/config"
	"soat/internal/vars"

	"github.com/redis/go-redis/v9"
)

type Redis struct {
	c   redis.UniversalClient
	cfg config.Redis
}

func newRedis(r config.Redis) *Redis {
	var tc *tls.Config
	if r.TLS {
		tc = &tls.Config{MinVersion: tls.VersionTLS12}
	}
	dial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, _, _ := net.SplitHostPort(addr)
		if m, ok := r.AddrMap[addr]; ok {
			addr = m
		}
		d := &net.Dialer{Timeout: 3 * time.Second}
		if tc == nil {
			return d.DialContext(ctx, network, addr)
		}
		c := tc.Clone()
		c.ServerName = host
		return (&tls.Dialer{NetDialer: d, Config: c}).DialContext(ctx, network, addr)
	}
	if r.Mode == "cluster" {
		return &Redis{redis.NewClusterClient(&redis.ClusterOptions{
			Addrs: r.Addrs, Username: r.Username, Password: r.Password, Dialer: dial,
		}), r}
	}
	return &Redis{redis.NewClient(&redis.Options{
		Addr: r.Addrs[0], Username: r.Username, Password: r.Password, DB: r.DB, Dialer: dial,
	}), r}
}

// Get reads type, TTL and full value of a key, whatever its type.
func (r *Redis) Get(ctx context.Context, key string) (Doc, error) {
	t := time.Now()
	typ, err := r.c.Type(ctx, key).Result()
	if err != nil {
		return nil, err
	}
	d := Doc{"key": key, "exists": typ != "none", "type": typ, "value": nil, "ttl_ms": nil}
	if cc, ok := r.c.(*redis.ClusterClient); ok {
		if n, err := cc.MasterForKey(ctx, key); err == nil {
			d["node"] = n.Options().Addr
		}
		if s, err := cc.ClusterKeySlot(ctx, key).Result(); err == nil {
			d["slot"] = s
		}
	}
	if typ == "none" {
		d["duration_ms"] = ms(time.Since(t))
		return d, nil
	}
	ttl, err := r.c.PTTL(ctx, key).Result()
	if err != nil {
		return nil, err
	}
	if ttl > 0 {
		d["ttl_ms"] = ttl.Milliseconds()
	}
	var v any
	switch typ {
	case "string":
		v, err = r.c.Get(ctx, key).Result()
	case "hash":
		v, err = r.c.HGetAll(ctx, key).Result()
	case "list":
		v, err = r.c.LRange(ctx, key, 0, 999).Result()
	case "set":
		var m []string
		m, err = r.c.SMembers(ctx, key).Result()
		slices.Sort(m)
		v = m
	case "zset":
		var z []redis.Z
		z, err = r.c.ZRangeWithScores(ctx, key, 0, 999).Result()
		l := make([]any, len(z))
		for i, x := range z {
			l[i] = Doc{"member": fmt.Sprint(x.Member), "score": x.Score}
		}
		v = l
	case "stream":
		var x []redis.XMessage
		x, err = r.c.XRevRangeN(ctx, key, "+", "-", 100).Result()
		l := make([]any, len(x))
		for i, m := range x {
			l[i] = Doc{"id": m.ID, "values": norm(m.Values)}
		}
		v = l
	default:
		return nil, fmt.Errorf("chưa hỗ trợ kiểu redis %q", typ)
	}
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	d["value"] = norm(v)
	withJSON(d)
	d["duration_ms"] = ms(time.Since(t))
	return d, nil
}

// Commands that read data only. Anything else needs allow_write.
var readCmds = strings.Fields(`get mget getrange strlen exists type ttl pttl expiretime pexpiretime hget hmget hgetall hexists hlen hkeys hvals
	hstrlen lrange llen lindex lpos scard sismember smismember smembers srandmember zrange zrangebyscore zrevrange zscore zmscore zcard zcount zrank
	zrevrank xlen xrange xrevrange xinfo xpending bitcount getbit pfcount geopos geodist geosearch ping dbsize time object memory scan hscan sscan zscan
	json.get json.type`)

// Commands no test should ever send: they block or wipe a shared server.
var bannedCmds = strings.Fields(`flushall flushdb shutdown debug config keys monitor replicaof slaveof failover cluster script function acl save bgsave swapdb migrate`)

// Do runs an arbitrary command.
func (r *Redis) Do(ctx context.Context, args []any) (Doc, error) {
	name := strings.ToLower(vars.ToString(args[0]))
	if slices.Contains(bannedCmds, name) {
		return nil, fmt.Errorf("lệnh redis %s bị chặn vì ảnh hưởng toàn server", strings.ToUpper(name))
	}
	if !r.cfg.AllowWrite && !slices.Contains(readCmds, name) {
		return nil, fmt.Errorf("lệnh redis %s cần allow_write: true trên kết nối", strings.ToUpper(name))
	}
	in := make([]any, len(args))
	for i, a := range args {
		in[i] = vars.ToString(a)
	}
	t := time.Now()
	v, err := r.c.Do(ctx, in...).Result()
	d := Doc{"exists": !errors.Is(err, redis.Nil), "value": nil}
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	if err == nil {
		d["value"] = norm(v)
		withJSON(d)
	}
	d["duration_ms"] = ms(time.Since(t))
	return d, nil
}

// withJSON adds a parsed view when a string value holds a JSON document.
func withJSON(d Doc) {
	if s, ok := d["value"].(string); ok && (strings.HasPrefix(s, "{") || strings.HasPrefix(s, "[")) {
		if v, err := vars.DecodeJSON([]byte(s)); err == nil {
			d["json"] = v
		}
	}
}

func norm(v any) any {
	switch t := v.(type) {
	case []string:
		l := make([]any, len(t))
		for i, x := range t {
			l[i] = x
		}
		return l
	case map[string]string:
		m := Doc{}
		for k, x := range t {
			m[k] = x
		}
		return m
	case map[string]any:
		m := Doc{}
		for k, x := range t {
			m[k] = norm(x)
		}
		return m
	case map[any]any:
		m := Doc{}
		for k, x := range t {
			m[fmt.Sprint(k)] = norm(x)
		}
		return m
	case []any:
		l := make([]any, len(t))
		for i, x := range t {
			l[i] = norm(x)
		}
		return l
	}
	return v
}

func info(s string) map[string]string {
	m := map[string]string{}
	for _, l := range strings.Split(s, "\n") {
		if k, v, ok := strings.Cut(strings.TrimSpace(l), ":"); ok {
			m[k] = v
		}
	}
	return m
}

func (r *Redis) probe(ctx context.Context) ([][2]any, string, error) {
	if err := r.c.Ping(ctx).Err(); err != nil {
		return nil, "", err
	}
	if cc, ok := r.c.(*redis.ClusterClient); ok {
		s, err := cc.ClusterInfo(ctx).Result()
		if err != nil {
			return nil, "", err
		}
		m := info(s)
		d := [][2]any{{"Chế độ", "cluster"}, {"Trạng thái", m["cluster_state"]}, {"Node", m["cluster_known_nodes"]},
			{"Master", m["cluster_size"]}, {"Slot sẵn sàng", m["cluster_slots_ok"] + "/16384"}}
		if m["cluster_state"] != "ok" || m["cluster_slots_ok"] != "16384" {
			return d, "cluster không phủ đủ slot", nil
		}
		return d, "", nil
	}
	s, err := r.c.Info(ctx).Result()
	if err != nil {
		return nil, "", err
	}
	m := info(s)
	n, _ := r.c.DBSize(ctx).Result()
	return [][2]any{{"Chế độ", "standalone"}, {"Phiên bản", m["redis_version"]}, {"Vai trò", m["role"]}, {"Bộ nhớ", m["used_memory_human"]},
		{"Client", m["connected_clients"]}, {"Số key", n}}, "", nil
}
