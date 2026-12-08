# 第 3 章：多源数据接入、连接器与不可变快照

**上一章留下的问题**：最小骨架和 `tasks.Tick` 已经能跑能停，但还接不了任何外部业务数据。一旦开始接入外部数据库和 SaaS，立刻会撞上四个硬核工程问题：
1. 用户填入的数据库密码和 API Key 怎么安全密封存库，且防止把 A 租户的密文挪到 B 租户行里解开？
2. 用户填入恶意内网地址（如 `169.254.169.254` 或 NAT64/6to4 伪装 IPv6）搞 SSRF 和 DNS Rebinding 怎么拦住？
3. 同步多张关联表（如 `accounts` 和 `subscriptions`）时怎么避免读出悬空外键？
4. 怎么把数据落成 S3 不可变快照，做到“行序变了、内容没变就不重写；内容变了精准算出 Delta 批次”？

**本章的做法（按需引入 + 代表性选材）**：`steps.py support 03` 只引入数据接入层及其直接依赖（`pkg/secretbox`、`snapshot`、`filesource`、`events`、`store/model`、`config`、`connector` 等，此时依然**不**引入 MySQL `store`、API 或后台 Worker）。`backend/connector/` 里有 15 种连接器（PG、MySQL、S3、Events 及 11 种高度雷同的 SaaS 连接器）；按照融合路线，11 个雷同 SaaS 连接器直接作为上游配套复用，本章集中手写最具代表性的 **9 个核心生产函数**——安全密封 `secretbox`（3）、SSRF `Guard`（2）、PostgreSQL 一致性快照与行流读（2）、不可变快照摘要与差分 `snapshot`（2）。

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

### 走一遍：Acme Corp 两轮快照的数据轨迹

- **第 1 轮**：PostgreSQL 开启统一 `RepeatableRead` 快照流式读取 6 张表 → `Digest` 算出与行序无关的内容哈希，落成不可变 `.jsonl.gz` 快照。
- **第 2 轮（无变更）**：即使查询行序全乱，排序去重后的 `Digest` 依然一字节不差 → 零 S3 写入、不触发下游图谱刷新。
- **第 3 轮（`invoices` 改了 1 行）**：`Compare` 仅凭每行 24 字节哈希就定位出变更键集合，再流式扫文件产出精准 `updates=1` 的 Delta 批次（第 5 章引入 `store` 和 `syncer` 后，我们再写 `syncer.readMode` 自动决定何时走全量快照、何时走 CDC 增量！）。

## 3.6 本章验收

```bash
cd "$LEARN/backend"
go build ./...
go test ./pkg/secretbox/... ./snapshot/... ./connector -run 'TestGuard|TestPostgres'
python3 "$UPSTREAM/guide/tools/steps.py" check 03 "$LEARN"
```

所有单测绿灯且 `steps.py check 03 "$LEARN"` 通过！

**新的症状出现了**：数据库和 SaaS 表已经能安全拉取并产出不可变快照与 Delta 批次了，但企业还有大量直接上传的 CSV/Parquet 文件和 PDF/MDX 会议纪要——怎么防止 10 MB 的 `.gz` 压缩炸弹把内存撑爆？怎么把畸形 PDF 关进内存沙箱？怎么清洗 MDX 代码又不让后面原文高亮的字节偏移全乱掉？第 4 章，我们只新增 12 个文件，攻克**文件源与非结构化文档流水线**！
