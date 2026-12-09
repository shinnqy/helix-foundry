# 第 3 章：多源数据接入、连接器与不可变快照

**上一章留下的问题**：最小骨架和 `tasks.Tick` 已经能跑能停，但还接不了任何外部业务数据。一旦开始接入外部数据库和 SaaS，立刻会撞上四个硬核工程问题：
1. 用户填入的数据库密码和 API Key 怎么安全密封存库，且防止把 A 租户的密文挪到 B 租户行里解开？
2. 用户填入恶意内网地址（如 `169.254.169.254` 或 NAT64/6to4 伪装 IPv6）搞 SSRF 和 DNS Rebinding 怎么拦住？
3. 同步多张关联表（如 `accounts` 和 `subscriptions`）时怎么避免读出悬空外键？
4. 怎么把数据落成 S3 不可变快照，做到“行序变了、内容没变就不重写；内容变了精准算出 Delta 批次”？

**本章的做法（极简按需引入 + 代表性选材）**：`backend/connector/` 原仓有 79 个文件（含 12 个高度雷同的 SaaS/MySQL 连接器与 39 个测试文件）。如果第 3 章全盘铺开，初学者立刻会被几十个雷同文件淹没。因此本章 `steps.py support 03` **只引入 3 类最具代表性的连接器**（`postgres`、`s3`、`events` 及公共底座共 15 个文件，`connector.NewCatalog` 先用精简注册表过渡），把其余 12 个雷同 SaaS 连接器和非本章单测全部推迟到第 12 章统一补齐！本章集中手写最具代表性的 **9 个核心生产函数**——安全密封 `secretbox`（3）、SSRF `Guard`（2）、PostgreSQL 一致性快照与行流读（2）、不可变快照摘要与差分 `snapshot`（2）。

```text
先看哪一层要改（第 3 章 9 个手写单元）：
backend/pkg/secretbox/secretbox.go  → NewKeyring / Seal / Open        轮换 AES-256-GCM + AAD 绑定行上下文
backend/connector/guard.go          → permits / DialContext           递归拆 NAT64/6to4 + 先解析后直拨防重绑定
backend/connector/postgres.go       → SourceSnapshot / pgCopyRows     RepeatableRead 统一快照 + row_to_json 流读
backend/snapshot/changes.go         → Digest / Compare                顺序无关内容摘要 + 新旧快照差分 Delta
```

## 本章任务卡

| | |
| --- | --- |
| **要解决什么** | 安全接入异构多源数据，解决凭证防跨行复制、防 SSRF/DNS Rebinding、跨表快照一致、顺序无关去重与增量 Delta 生成 |
| **要实现什么** | `secretbox` 3 函数、`guard` 2 函数、`postgres` 2 函数、`snapshot` 2 函数（共 9 个生产函数） |
| **要调用什么** | `crypto/aes`、`cipher.NewGCM`、`net/netip`、`pgx/v5`、`crypto/sha256`、`slices.SortFunc` |
| **为什么这样做** | 把安全底座、不可变快照、增量差分与连接器抽象解耦，无论上游是 PostgreSQL CDC、MySQL Binlog、S3 还是 SaaS API，下游同步编排器（第 5 章）和图谱加载器看到的永远是统一的不可变 `.jsonl.gz` 与 Delta 批次 |

## 3.1 准备本章工作区

```bash
python3 "$UPSTREAM/guide/tools/steps.py" support 03 "$LEARN"
python3 "$UPSTREAM/guide/tools/steps.py" files 03 | grep "^edit"
```

确认编辑清单为：`secretbox.go`、`guard.go`、`postgres.go`、`snapshot/changes.go`（其余 SaaS 连接器与模型结构体作为编译配套自动就位）。

## 3.2 第一道安全防线：轮换式 AES-256-GCM 凭证密封（`secretbox.go`）

连接器凭证保存在 `connectors.secret_ciphertext` 与 `secret_key_id` 两列里。如果只做普通 AES 加密，数据库里把 A 行的密文复制到 B 行照样能解开。本项目用 **AAD（附加认证数据）同时绑定 `keyID` 和 `"connector:" + connectorID`**，彻底堵死跨行复制和改 `keyID` 攻击！

在 `backend/pkg/secretbox/secretbox.go` 中依次实现 `NewKeyring`、`Seal`、`Open`：

<!-- implement: secretbox-NewKeyring -->

```go
func NewKeyring(current string, keys map[string][]byte) (*Keyring, error) {
	if _, ok := keys[current]; !ok {
		return nil, fmt.Errorf("secretbox: current key %q is not in the keyring", current)
	}
	aeads := make(map[string]cipher.AEAD, len(keys))
	for id, key := range keys {
		if !keyIDRE.MatchString(id) {
			return nil, fmt.Errorf("secretbox: key id %q is invalid", id)
		}
		if len(key) != keyBytes {
			return nil, fmt.Errorf("secretbox: key %q must be %d bytes", id, keyBytes)
		}
		block, err := aes.NewCipher(key)
		if err != nil {
			return nil, fmt.Errorf("secretbox: key %q: %w", id, err)
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			return nil, fmt.Errorf("secretbox: key %q: %w", id, err)
		}
		aeads[id] = aead
	}
	return &Keyring{current: current, aeads: aeads}, nil
}
```

<!-- implement: secretbox-Seal -->

```go
func (k *Keyring) Seal(plaintext []byte, context string) (sealed []byte, keyID string, err error) {
	nonce := make([]byte, nonceBytes)
	if _, err := rand.Read(nonce); err != nil {
		return nil, "", fmt.Errorf("secretbox: nonce: %w", err)
	}
	aead := k.aeads[k.current]
	return aead.Seal(nonce, nonce, plaintext, associatedData(k.current, context)), k.current, nil
}
```

<!-- implement: secretbox-Open -->

```go
func (k *Keyring) Open(sealed []byte, keyID, context string) ([]byte, error) {
	aead, ok := k.aeads[keyID]
	if !ok || len(sealed) < nonceBytes+aead.Overhead() {
		return nil, ErrOpen
	}
	plaintext, err := aead.Open(nil, sealed[:nonceBytes], sealed[nonceBytes:], associatedData(keyID, context))
	if err != nil {
		return nil, ErrOpen
	}
	return plaintext, nil
}
```

**逐行看 `secretbox.go`：**
- **`aead.Seal(nonce, nonce, plaintext, associatedData(...))`**：第一个参数 `dst = nonce`，直接把加密结果（密文 + 16 字节 GCM Tag）追加在 12 字节随机 `nonce` 后面，解密时切出 `sealed[:nonceBytes]` 和 `sealed[nonceBytes:]` 即可，简洁零额外结构体。
- **`len(sealed) < nonceBytes+aead.Overhead()` 与统一返回 `ErrOpen`**：无论密钥不存在、密文太短、上下文不匹配还是密文被改了 1 bit，全部返回同一个不透明错误 `ErrOpen`，不给攻击者任何错误预言机。

## 3.3 第二道安全防线：SSRF 与 DNS Rebinding 防护（`connector/guard.go`）

用户填外部数据库或 HTTP API 地址时，必须拦住内网地址、回环地址、云元数据 `169.254.169.254`、CGNAT（`100.64.0.0/10`），甚至拦住用 **NAT64（`64:ff9b::/96`）和 6to4（`2002::/16`）包装出来的伪装 IPv6**！

在 `backend/connector/guard.go` 中实现 `permits` 和 `DialContext`：

<!-- implement: guard-permits -->

```go
func (g Guard) permits(addr netip.Addr) bool {
	addr = addr.Unmap()
	if g.AllowPrivate {
		return addr.IsValid()
	}
	if b := addr.As16(); nat64.Contains(addr) {
		return g.permits(netip.AddrFrom4([4]byte(b[12:16])))
	} else if sixToFour.Contains(addr) {
		return g.permits(netip.AddrFrom4([4]byte(b[2:6])))
	}
	if !addr.IsGlobalUnicast() || addr.IsPrivate() || addr.IsLoopback() || addr.IsLinkLocalUnicast() {
		return false
	}
	for _, p := range blockedPrefixes {
		if p.Contains(addr) {
			return false
		}
	}
	return true
}
```

<!-- implement: guard-DialContext -->

```go
func (g Guard) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	addrs, err := g.Resolve(ctx, host)
	if err != nil {
		return nil, err
	}
	dialer := net.Dialer{Timeout: 10 * time.Second}
	var lastErr error
	for _, addr := range addrs {
		conn, err := dialer.DialContext(ctx, network, net.JoinHostPort(addr.String(), port))
		if err == nil {
			return conn, nil
		}
		lastErr = err
	}
	return nil, lastErr
}
```

**逐行看 `guard.go`：**
- **`addr = addr.Unmap()`**：把 IPv4-mapped IPv6（如 `::ffff:127.0.0.1`）还原成纯 IPv4，防止绕过 IPv4 前缀检查。
- **递归解包 `nat64` 和 `sixToFour`**：如果有人传 `64:ff9b::10.0.0.1`，标准库的 `IsPrivate()` 会把它误判成公网 IPv6！拆出内嵌的 4 字节 IPv4 递归再判一次 `g.permits(...)`，彻底封死漏洞。
- **`DialContext` 先 `Resolve` 再直接拨号到已验 IP**：`Resolve` 会拒绝返回了**任意一个**非法 IP 的域名，然后直接连 `addr.String()` 而不是重新把 `host` 交给操作系统 DNS，彻底消除 TOCTOU 的 DNS Rebinding！
- 另外顺手注意 `backend/connector/connector.go` 里的 `Targeted` 接口：修改连接器配置时若目标主机/端口/TLS 变了，绝不复用旧凭证，防凭证外泄。

## 3.4 连接器能力族与 PostgreSQL 统一快照读取（`connector/postgres.go`）

浏览一下配套文件 `backend/connector/connector.go` 与 `changes.go`：每种数据源只需实现最小的 `Kind` 接口（`Prepare`/`Discover`/`Hint`/`Sync`），按能力组合可选接口：`SnapshotKind`（跨表统一快照）、`ChangeReader`（游标/CDC 增量）、`Releaser`（删除/暂停时清理 PG 复制槽防撑爆客户 WAL 盘）、`DocumentKind`/`PassKind`（单次遍历产出表与文档）。

现在在 `backend/connector/postgres.go` 实现最代表性的两个方法：**多表一致性快照 `SourceSnapshot`** 与 **服务端直出 JSON 行流 `pgCopyRows`**（PG 的 `pgoutput` CDC 逻辑在同目录配套文件 `postgres_cdc.go` 中，核心思路是 `EXPORT_SNAPSHOT` 衔接初始全量 + WAL 收变更主键再按主键回查完整行防 TOAST 缺失）：

<!-- implement: postgres-SourceSnapshot -->

```go
func (k *postgresKind) SourceSnapshot(ctx context.Context, src Source) (SourceSnapshot, error) {
	s, err := decodePostgresSettings(src.Settings)
	if err != nil {
		return SourceSnapshot{}, err
	}
	if s.Snapshot != "" {
		return SourceSnapshot{Source: src, Close: func() {}}, nil
	}
	conn, err := k.connect(ctx, s.DatabaseSettings, src.Secret)
	if err != nil {
		return SourceSnapshot{}, connectFailure(err)
	}
	// Closing the connection ends the transaction, and the snapshot with it.
	end := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = conn.Close(ctx) // best-effort: the server ends the transaction with the connection
	}
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		end()
		return SourceSnapshot{}, connectFailure(err)
	}
	if _, err := tx.Exec(ctx, "SET LOCAL idle_in_transaction_session_timeout = 0"); err != nil {
		end()
		return SourceSnapshot{}, fmt.Errorf("keep the snapshot's transaction open: %w", err)
	}
	read := src
	read.held = tx
	return SourceSnapshot{Source: read, Close: end}, nil
}
```

<!-- implement: postgres-pgCopyRows -->

```go
func pgCopyRows(ctx context.Context, tx pgx.Tx, schema, table string, w RowWriter) error {
	rows, err := tx.Query(ctx, "SELECT "+pgRowJSON+" FROM "+pgx.Identifier{schema, table}.Sanitize()+" t")
	if err != nil {
		return fmt.Errorf("read %s.%s: %w", schema, table, err)
	}
	defer rows.Close()
	for rows.Next() {
		var row []byte
		if err := rows.Scan(&row); err != nil {
			return fmt.Errorf("read %s.%s: %w", schema, table, err)
		}
		if err := w.WriteJSON(row); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read %s.%s: %w", schema, table, err)
	}
	return nil
}
```

**逐行看 `postgres.go`：**
- **`if s.Snapshot != ""` 直接透传**：如果是 CDC `Start()` 已经通过 `EXPORT_SNAPSHOT` 导出的快照名，每张表会直接 `SET TRANSACTION SNAPSHOT`，无需再另开重复快照。
- **`SET LOCAL idle_in_transaction_session_timeout = 0`**：很多云 PostgreSQL 默认 5 分钟踢掉空闲事务；当同步 10 张大表中间在上传前一张表到 S3 时，这个事务会暂时空闲，不关掉这个超时就会把后续表全踢断！
- **`SELECT row_to_json(t)::text` + `w.WriteJSON(row)`**：让 Postgres 直接序列化成 JSON 字节流，Go 侧完全跳过 `map[string]any` 反射与二次 JSON 编码，既省 CPU 又保留精确类型；且用 `pgx.Identifier{schema, table}.Sanitize()` 杜绝 SQL 注入。

## 3.5 不可变快照摘要与增量差分（`snapshot/changes.go`）

同步出来的表落为 S3 不可变文件 `ws/<ws>/connectors/<conn>/<table>/<id>.jsonl.gz`。为什么不能直接对文件算 SHA-256 来判断表有没有变化？因为数据库两次全表扫描返回的行顺序可能不同！

在 `backend/snapshot/changes.go` 中实现顺序无关的 **`Digest`** 和精准生成 Delta 批次的 **`Compare`**：

<!-- implement: snapshot-Digest -->

```go
func Digest(pairs []Pair, keyed bool) []byte {
	pairs = settle(pairs, keyed)
	slices.SortFunc(pairs, func(a, b Pair) int {
		if c := bytes.Compare(a.Key[:], b.Key[:]); c != 0 {
			return c
		}
		return bytes.Compare(a.Row[:], b.Row[:])
	})
	h := sha256.New()
	for _, p := range pairs {
		h.Write(p.Key[:])
		h.Write(p.Row[:])
	}
	return h.Sum(nil)
}
```

<!-- implement: snapshot-Compare -->

```go
func Compare(prevPath string, w *Writer, windowed bool, batch *BatchWriter) (Counts, error) {
	key := w.key
	old := map[[16]byte][8]byte{}
	if err := eachLine(prevPath, func(line []byte) error {
		p, _, err := pairOf(line, key)
		if err != nil {
			return err
		}
		old[p.Key] = p.Row
		return nil
	}); err != nil {
		return Counts{}, err
	}
	latest := map[[16]byte][8]byte{}
	for _, p := range w.pairs {
		latest[p.Key] = p.Row
	}
	var counts Counts
	changed := map[[16]byte]bool{}
	for k, row := range latest {
		prev, ok := old[k]
		switch {
		case !ok:
			counts.Inserts++
			changed[k] = true
		case prev != row:
			counts.Updates++
			changed[k] = true
		}
	}
	deleted := map[[16]byte]bool{}
	if !windowed {
		for k := range old {
			if _, ok := latest[k]; !ok {
				counts.Deletes++
				deleted[k] = true
			}
		}
	}
	if !counts.Changed() {
		return counts, nil
	}
	if err := w.finish(); err != nil {
		return Counts{}, err
	}
	written := map[[16]byte]bool{}
	if err := eachLine(w.file.Name(), func(line []byte) error {
		p, fields, err := pairOf(line, key)
		if err != nil {
			return err
		}
		if !changed[p.Key] || written[p.Key] || latest[p.Key] != p.Row {
			return nil
		}
		written[p.Key] = true
		return batch.upsert(fields, key, line)
	}); err != nil {
		return Counts{}, err
	}
	if len(deleted) == 0 {
		return counts, nil
	}
	err := eachLine(prevPath, func(line []byte) error {
		p, fields, err := pairOf(line, key)
		if err != nil {
			return err
		}
		if !deleted[p.Key] {
			return nil
		}
		delete(deleted, p.Key)
		return batch.delete(fields, key)
	})
	return counts, err
}
```

**逐行看 `snapshot/changes.go`：**
- **`settle(pairs, keyed)` + `slices.SortFunc`**：先对有主键表按“后出现者胜出（last-writer-wins）”去重，再按 `(Key, Row)` 排序后统一哈希。只要逻辑行集合没变，哪怕行序全乱，`Digest` 也一字节不差，直接跳过 S3 上传和下游图谱刷新！
- **`Compare` 内存极度克制**：在内存里只存 `map[[16]byte][8]byte`（每行仅 24 字节哈希，不存原始 JSON），比出 `changed` 和 `deleted` 键集合后，再各自流式扫一遍新/旧文件写出 `upsert`/`delete` 到 `batch`！
- **`if !windowed`**：像某些按最近 30 天拉取的窗口表（`Windowed: true`），旧行滑出窗口不等于被删除，因此绝不生成 `delete` 变更！

## 3.6 衔接第 2 章：把连接器、安全防线与快照接进 `cmd/foundry`

核心算法写完了，不能只躺在包里当“孤岛代码”。现在我们直接把 `secretbox`、`connector.Guard`、`postgresKind`（`SourceSnapshot` + `pgCopyRows`）和 `snapshot`（`Digest` + `Compare`）挂到第 2 章搭建好的 `cmd/foundry` `:8081` 业务总线上，让 `cmd/foundry` 立刻具备真实的多源接入与增量差分能力！

在 `backend/cmd/foundry/main.go` 的 `// +guide:imports` 前补充依赖包：

<!-- insert-before: backend/cmd/foundry/main.go :: // +guide:imports -->

```go
	"bytes"
	"encoding/hex"
	"io"
	"path/filepath"
	"strings"
	"sync"

	"github.com/helixdb/helix-foundry/backend/connector"
	"github.com/helixdb/helix-foundry/backend/pkg/secretbox"
	"github.com/helixdb/helix-foundry/backend/snapshot"
```

在 `// +guide:routes` 前把连接器路由挂进 `apiMux`：

<!-- insert-before: backend/cmd/foundry/main.go :: // +guide:routes -->

```go
	registerCh03Connectors(apiMux, *dataDir)
```

在 `// +guide:handlers` 前实现 `registerCh03Connectors`（用本地磁盘目录承接不可变快照，完整驱动本章手写的全部 9 个函数）：

<!-- insert-before: backend/cmd/foundry/main.go :: // +guide:handlers -->

```go
type localSnapStore struct{ dir string }

func (s localSnapStore) Put(_ context.Context, key string, body io.ReadSeeker) error {
	dst := filepath.Join(s.dir, filepath.FromSlash(key))
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	f, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	_, err = io.Copy(f, body)
	return err
}

func (s localSnapStore) Open(_ context.Context, key string) (io.ReadCloser, error) {
	return os.Open(filepath.Join(s.dir, filepath.FromSlash(key)))
}

func (s localSnapStore) Delete(_ context.Context, key string) error {
	return os.Remove(filepath.Join(s.dir, filepath.FromSlash(key)))
}

type storedConnector struct {
	ID           string
	Settings     json.RawMessage
	SealedSecret []byte
	KeyID        string
	AllowPrivate bool
	LastDigest   map[string][]byte
	LastPath     map[string]string
}

func registerCh03Connectors(mux *http.ServeMux, dataDir string) {
	k1 := bytes.Repeat([]byte{0x11}, 32)
	k2 := bytes.Repeat([]byte{0x22}, 32)
	ring, err := secretbox.NewKeyring("v1", map[string][]byte{"v1": k1, "v2": k2})
	if err != nil {
		panic(err)
	}
	var mu sync.Mutex
	conns := map[string]*storedConnector{}
	snaps := localSnapStore{dir: filepath.Join(dataDir, "snapshots")}
	var seq atomic.Int64

	// 1) 创建连接器：先做 SSRF Guard 拦截测试，再用 secretbox 绑定 connector ID 密封密码
	mux.HandleFunc("POST /v1/connectors", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID           string          `json:"id"`
			Host         string          `json:"host"`
			Port         int             `json:"port"`
			Settings     json.RawMessage `json:"settings"`
			Secret       string          `json:"secret"`
			AllowPrivate bool            `json:"allow_private"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		guard := connector.Guard{AllowPrivate: req.AllowPrivate}
		if req.Host != "" {
			port := req.Port
			if port == 0 {
				port = 5432
			}
			conn, err := guard.DialContext(r.Context(), "tcp", net.JoinHostPort(req.Host, fmt.Sprintf("%d", port)))
			if err != nil {
				status := http.StatusBadGateway
				if errors.Is(err, connector.ErrPrivateAddress) {
					status = http.StatusBadRequest
				}
				writeJSON(w, status, map[string]any{"error": err.Error(), "blocked_private": errors.Is(err, connector.ErrPrivateAddress)})
				return
			}
			_ = conn.Close()
		}
		sealed, keyID, err := ring.Seal([]byte(req.Secret), connector.SecretContext(req.ID))
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		mu.Lock()
		conns[req.ID] = &storedConnector{
			ID: req.ID, Settings: req.Settings, SealedSecret: sealed, KeyID: keyID, AllowPrivate: req.AllowPrivate,
			LastDigest: map[string][]byte{}, LastPath: map[string]string{},
		}
		mu.Unlock()
		writeJSON(w, http.StatusCreated, map[string]any{
			"id": req.ID, "key_id": keyID, "ciphertext_bytes": len(sealed),
		})
	})

	// 2) 校验 AAD 绑定：用原 ID 解密成功，换另一个 ID 解密必须返回 ErrOpen
	mux.HandleFunc("POST /v1/connectors/{id}/verify-seal", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		asID := r.URL.Query().Get("as")
		if asID == "" {
			asID = id
		}
		mu.Lock()
		c := conns[id]
		mu.Unlock()
		if c == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "connector not found"})
			return
		}
		plain, err := ring.Open(c.SealedSecret, c.KeyID, connector.SecretContext(asID))
		if err != nil {
			writeJSON(w, http.StatusForbidden, map[string]any{"error": err.Error(), "is_err_open": errors.Is(err, secretbox.ErrOpen)})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"opened": true, "secret_len": len(plain), "key_id": c.KeyID})
	})

	// 3) 触发真实 PostgreSQL 跨表一致快照同步 + 顺序无关 Digest + 增量 Compare
	mux.HandleFunc("POST /v1/connectors/{id}/sync", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		windowed := r.URL.Query().Get("windowed") == "true"
		pause, _ := time.ParseDuration(r.URL.Query().Get("pause_after_first"))
		mu.Lock()
		c := conns[id]
		mu.Unlock()
		if c == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "connector not found"})
			return
		}
		plain, err := ring.Open(c.SealedSecret, c.KeyID, connector.SecretContext(c.ID))
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		cat := connector.NewCatalog(connector.DefaultEndpoints(), connector.Guard{AllowPrivate: c.AllowPrivate}, connector.S3Options{}, connector.EventsOptions{})
		kind, err := cat.Kind("postgres")
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		prepared, err := kind.Prepare(connector.Source{Settings: c.Settings, Secret: string(plain), ConnectorID: c.ID})
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		src := connector.Source{Settings: prepared, Secret: string(plain), ConnectorID: c.ID, ForSync: true}
		disc, err := kind.Discover(r.Context(), src)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		snap, err := kind.(connector.SnapshotKind).SourceSnapshot(r.Context(), src)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		defer snap.Close()

		type tableReport struct {
			Table     string `json:"table"`
			Rows      int64  `json:"rows"`
			Digest    string `json:"digest"`
			Unchanged bool   `json:"unchanged"`
			Inserts   int64  `json:"inserts"`
			Updates   int64  `json:"updates"`
			Deletes   int64  `json:"deletes"`
		}
		var reports []tableReport
		for i, tbl := range disc.Tables {
			if i == 1 && pause > 0 {
				time.Sleep(pause)
			}
			sw, err := snapshot.NewWriter(dataDir, 100000, 64<<20)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
				return
			}
			writtenTbl, err := kind.Sync(r.Context(), snap.Source, tbl, sw)
			if err != nil {
				_ = sw.Close()
				writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
				return
			}
			pairs, err := sw.Hash(writtenTbl.PrimaryKey)
			if err != nil {
				_ = sw.Close()
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
				return
			}
			digest := snapshot.Digest(pairs, len(writtenTbl.PrimaryKey) > 0)
			mu.Lock()
			prevDigest := c.LastDigest[writtenTbl.Name]
			prevPath := c.LastPath[writtenTbl.Name]
			mu.Unlock()

			rep := tableReport{Table: writtenTbl.Name, Rows: sw.Rows(), Digest: hex.EncodeToString(digest)}
			if bytes.Equal(prevDigest, digest) {
				rep.Unchanged = true
			} else {
				if prevPath != "" {
					bw, err := snapshot.NewBatchWriter(dataDir)
					if err != nil {
						_ = sw.Close()
						writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
						return
					}
					counts, err := snapshot.Compare(prevPath, sw, windowed, bw)
					_ = bw.Close()
					if err != nil {
						_ = sw.Close()
						writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
						return
					}
					rep.Inserts, rep.Updates, rep.Deletes = counts.Inserts, counts.Updates, counts.Deletes
				}
				key := snapshot.Key("ws-local", c.ID, writtenTbl.Name, fmt.Sprintf("snap-%d", seq.Add(1)))
				if err := sw.Upload(r.Context(), snaps, key); err != nil {
					_ = sw.Close()
					writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
					return
				}
				mu.Lock()
				c.LastDigest[writtenTbl.Name] = digest
				c.LastPath[writtenTbl.Name] = filepath.Join(snaps.dir, filepath.FromSlash(key))
				mu.Unlock()
			}
			_ = sw.Close()
			reports = append(reports, rep)
		}
		writeJSON(w, http.StatusOK, map[string]any{"connector": c.ID, "tables": reports})
	})

	// 4) 顺序无关 Digest 快速实测（不依赖外部库也可立即验证行序打乱后摘要一致）
	mux.HandleFunc("POST /v1/snapshots/order-check", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Key  []string          `json:"key"`
			Rows []json.RawMessage `json:"rows"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		hashOrder := func(rows []json.RawMessage) (string, error) {
			sw, err := snapshot.NewWriter(dataDir, 10000, 16<<20)
			if err != nil {
				return "", err
			}
			defer func() { _ = sw.Close() }()
			for _, row := range rows {
				if err := sw.WriteJSON([]byte(strings.TrimSpace(string(row)))); err != nil {
					return "", err
				}
			}
			pairs, err := sw.Hash(req.Key)
			if err != nil {
				return "", err
			}
			return hex.EncodeToString(snapshot.Digest(pairs, len(req.Key) > 0)), nil
		}
		d1, err := hashOrder(req.Rows)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		rev := make([]json.RawMessage, len(req.Rows))
		for i := range req.Rows {
			rev[len(req.Rows)-1-i] = req.Rows[i]
		}
		d2, err := hashOrder(rev)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"digest_forward": d1, "digest_reversed": d2, "equal": d1 == d2})
	})
}
```

## 3.7 本章验收（脱离原项目，在 `$LEARN` 中独立实跑 + 本地 Docker PostgreSQL）

### 第一步：启动本地 PostgreSQL 容器并灌入 Acme 关联表

```bash
docker run -d --rm --name foundry-lab-pg \
  -p 127.0.0.1:5433:5432 \
  -e POSTGRES_USER=acme -e POSTGRES_PASSWORD=acme -e POSTGRES_DB=acme \
  postgres:16

# 等待就绪后创建两张关联表（accounts 与 subscriptions）
until docker exec foundry-lab-pg pg_isready -U acme -d acme >/dev/null 2>&1; do sleep 1; done
docker exec -i foundry-lab-pg psql -U acme -d acme <<'SQL'
CREATE TABLE accounts (
  account_id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  segment TEXT NOT NULL
);
CREATE TABLE subscriptions (
  sub_id TEXT PRIMARY KEY,
  account_id TEXT NOT NULL REFERENCES accounts(account_id),
  plan TEXT NOT NULL,
  mrr INT NOT NULL
);
INSERT INTO accounts VALUES ('ACC-1', 'Northwind', 'enterprise'), ('ACC-2', 'Globex', 'midmarket');
INSERT INTO subscriptions VALUES ('SUB-1', 'ACC-1', 'Enterprise', 5000), ('SUB-2', 'ACC-2', 'Pro', 1200);
SQL
```

### 第二步：启动你自己在 `$LEARN` 中写出的 `cmd/foundry`

```bash
cd "$LEARN/backend"
go run ./cmd/foundry
```

### 第三步：逐项用 `curl` + `psql` 实测 5 大核心能力

另开一个终端依次运行：

**① 验证 SSRF 防线拦截云元数据、NAT64 和 6to4 伪装 IPv6：**
```bash
for host in 169.254.169.254 64:ff9b::10.0.0.1 2002:0a00:0001::1; do
  echo "=== Testing SSRF host: $host ==="
  curl -s -X POST http://127.0.0.1:8081/v1/connectors \
    -H 'Content-Type: application/json' \
    -d "{\"id\":\"evil\",\"host\":\"$host\",\"port\":5432,\"secret\":\"x\",\"allow_private\":false}"
done
```
预期：全部返回 `400` 与 `"blocked_private":true`。

**② 注册本地 Acme PostgreSQL 并验证 `secretbox` AAD 防跨行复制：**
```bash
curl -s -X POST http://127.0.0.1:8081/v1/connectors \
  -H 'Content-Type: application/json' \
  -d '{"id":"acme-pg","host":"127.0.0.1","port":5433,"allow_private":true,"secret":"acme","settings":{"host":"127.0.0.1","port":5433,"database":"acme","user":"acme","sslmode":"disable"}}'

# 用自己的 ID 解密 → 成功
curl -s -X POST http://127.0.0.1:8081/v1/connectors/acme-pg/verify-seal
# 伪装成另一个连接器 ID 企图解开同一份密文 → 必须返回 403 + is_err_open: true！
curl -s -X POST 'http://127.0.0.1:8081/v1/connectors/acme-pg/verify-seal?as=other-tenant'
```

**③ 验证真实 PostgreSQL 跨表一致性快照（防悬空外键）：**
```bash
# 同步表 1 (accounts) 后暂停 3 秒再读表 2 (subscriptions)
curl -s -X POST 'http://127.0.0.1:8081/v1/connectors/acme-pg/sync?pause_after_first=3s' &
SYNC_PID=$!
sleep 1
# 趁两次读表之间，往真实 PG 同时插入新客户 ACC-3 与新订阅 SUB-3！
docker exec -i foundry-lab-pg psql -U acme -d acme -c \
  "INSERT INTO accounts VALUES ('ACC-3','Initech','smb'); INSERT INTO subscriptions VALUES ('SUB-3','ACC-3','Starter',300);"
wait $SYNC_PID
```
预期：响应中 **`accounts` 为 2 行，`subscriptions` 也严格为 2 行**（因为 `SourceSnapshot` 用 `RepeatableRead` 把两张表钉在了同一快照时刻，绝不会出现 `accounts=2` 却读出指向 `ACC-3` 的悬空外键 `SUB-3`！）。

**④ 验证顺序无关去重摘要（`Digest`）：**
```bash
# 立即再同步一次（此时 ACC-3/SUB-3 已在库里，先记下新快照）
curl -s -X POST http://127.0.0.1:8081/v1/connectors/acme-pg/sync
# 无变更再同步一次 → unchanged 必须为 true，digest 逐字节相同！
curl -s -X POST http://127.0.0.1:8081/v1/connectors/acme-pg/sync
# 正序 vs 逆序行集直接比对 → equal 必须为 true！
curl -s -X POST http://127.0.0.1:8081/v1/snapshots/order-check \
  -H 'Content-Type: application/json' \
  -d '{"key":["id"],"rows":[{"id":"1","v":"a"},{"id":"2","v":"b"},{"id":"3","v":"c"}]}'
```

**⑤ 验证精准增量 Delta（`Compare` 1 增 1 改 1 删 + 窗口表不误删）：**
```bash
docker exec -i foundry-lab-pg psql -U acme -d acme <<'SQL'
INSERT INTO accounts VALUES ('ACC-4', 'Umbrella', 'enterprise');
UPDATE accounts SET segment = 'strategic' WHERE account_id = 'ACC-1';
DELETE FROM subscriptions WHERE sub_id = 'SUB-3';
DELETE FROM accounts WHERE account_id = 'ACC-3';
SQL
curl -s -X POST http://127.0.0.1:8081/v1/connectors/acme-pg/sync
```
预期：`public.accounts` 精确输出 **`"inserts":1,"updates":1,"deletes":1`**，`public.subscriptions` 精确输出 **`"deletes":1`**！若带上 `?windowed=true` 再删一行测试，`deletes` 必为 `0`。

（实验完毕后可运行 `docker stop foundry-lab-pg` 清理容器。）

**如果结果不对：**
| 现象 | 最可能的原因 |
| --- | --- |
| `64:ff9b::10.0.0.1` 没被拦住 | `guard.permits` 漏了 `nat64.Contains(addr)` 解包成 IPv4 后递归判断 |
| `?as=other-tenant` 竟然解开了密文 | `secretbox.Seal` 或 `Open` 没把 `associatedData(keyID, context)` 传进 GCM AAD |
| 第 3 步并发写入时读出 `accounts=2, subscriptions=3` | `postgres.SourceSnapshot` 没把 `tx` 赋给 `read.held` 或隔离级别不是 `pgx.RepeatableRead` |
| `order-check` 返回 `"equal":false` | `snapshot.Digest` 忘了按 `(Key, Row)` 排序后再喂给 SHA-256 |

### 第四步：边界单测与代码基准核对

```bash
cd "$LEARN/backend"
go build ./...
go test -v ./pkg/secretbox/... ./snapshot/...
go test -v ./connector -run 'TestGuard'
python3 "$UPSTREAM/guide/tools/steps.py" check 03 "$LEARN"
```

所有现象、单测与 `steps.py check 03 "$LEARN"` 全部绿灯！

**新的症状出现了**：现在你自己的 `cmd/foundry` 已经能安全接入真实 PostgreSQL 并产出不可变快照与增量 Delta 了，但企业还有大量直接上传的 CSV/Parquet 文件和 PDF/MDX 会议纪要——怎么防止 10 MB 的 `.gz` 压缩炸弹把内存撑爆？怎么把畸形 PDF 关进 WASM 沙箱？怎么清洗 MDX 代码又不让后面原文高亮的字节偏移全乱掉？第 4 章，我们攻克**文件源与非结构化文档流水线**，并直接把它们挂进 `cmd/foundry` 的 `:8081` 服务里现场实测！
