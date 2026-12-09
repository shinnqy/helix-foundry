# 第 4 章：文件源、非结构化文档与解析流水线

**上一章留下的问题**：结构化数据库和 SaaS 表已经能同步为不可变快照，但企业知识还有一半躺在文件里：
1. 用户上传的 CSV、TSV、JSON、Parquet 表格文件，以及 S3 桶里带 Hive 分区目录的压缩分片——一个恶意 `.gz` 压缩炸弹或 200 MB 的单行 JSON 就能瞬间把后端 OOM 打崩；
2. 不同行的列类型不一致（第 1 行 `100` 是整数，第 5000 行 `100.5` 是浮点），流式扫描时怎么安全合并类型？
3. 客户合同 PDF 用 CGO 调 C++ 解析器，一旦遇到加密或畸形文件就可能让整个 Go 进程段错误崩溃，而且扫描版 PDF、Emoji 和生僻汉字都极易出乱码；
4. `.mdx` 文档里夹杂 `import ...` 和 `{expr}` JSX 表达式，直接删掉会让后面第 9 章按 UTF-8 字节偏移高亮原文时全篇错位！

**本章的做法**：直传流程（`api/documents.go` Presigned PUT + `CompleteFoundryDocumentUpload` 服务端 SHA-256 校验）与 S3 文件布局分组（`filesource/layout.go`）已作为配套框架就位，本章亲手实现最核心的 **5 个防崩、防炸弹、保偏移生产函数**。

```text
先看哪一层要改（第 4 章 5 个手写单元）：
backend/filesource/budget.go     → (*budgetReader).Read   单行上限 + 跨文件共享解压预算（防 Zip-Bomb）
backend/filesource/schema.go     → join                   两遍流式表推断的类型格（Type Lattice）合并规则
backend/document/mdx.go          → BlankMDX               字节保长 MDX 脱敏入口
                                 → (*mdxBlanker).run      跳过 frontmatter/围栏代码块，等长空格抹除 ESM 与 JSX
backend/document/read/pdf.go     → (*PDFs).Text           wazero WASM 沙箱 PDFium 提取 + \f 分页 + 扫描版检测
```

## 本章任务卡

| | |
| --- | --- |
| **要解决什么** | 安全解析任意大小的压缩表文件、畸形 PDF 与含代码的 MDX 文档，保证内存封顶、进程不崩、字节偏移 1 字节不偏 |
| **要实现什么** | `filesource-budgetRead`、`filesource-join`、`document-BlankMDX`、`document-mdxBlanker-run`、`pdf-Text`（5 个生产函数） |
| **要调用什么** | `io.Reader` 装饰器、`context.AfterFunc`、`go-pdfium`（WASM `FPDFText_GetText`）、`bytes.Clone` |
| **为什么这样做** | 一切解压与解析必须在进入 JSON/CSV 解码器前就掐断超限流量；PDF 在一次性销毁的 WASM 沙箱里跑（零 CGO、512 MiB 硬顶）；MDX 脱敏保持 `len(out) == len(in)` 为原文溯源高亮打死地基 |

## 4.1 准备本章工作区

```bash
python3 "$UPSTREAM/guide/tools/steps.py" support 04 "$LEARN"
python3 "$UPSTREAM/guide/tools/steps.py" files 04 | grep "^edit"
```

## 4.2 防压缩炸弹与超长单行：`budgetReader.Read`（`filesource/budget.go`）

标准库 `encoding/json` 或 `encoding/csv` 在读到一条没有换行符的 500 MB 恶意单行时，会一口气把内存吃光。本项目把所有解压后的输入流都套上一层 `budgetReader`，同时卡死**单条记录上限 `maxRecord`**（靠每次读完一条记录调用 `mark(offset)` 刷新起点 `boundary`）和**跨多文件共享的总解压字节预算 `total.left`**！

在 `backend/filesource/budget.go` 实现 `Read`：

<!-- implement: filesource-budgetRead -->

```go
func (b *budgetReader) Read(p []byte) (int, error) {
	if b.err != nil {
		return 0, b.err
	}
	if err := b.ctx.Err(); err != nil {
		return 0, b.fail(err)
	}
	room := b.maxRecord - (b.read - b.boundary)
	if room <= 0 {
		return 0, b.fail(because(ErrRecordTooLarge, "a record over %s", sizeText(b.maxRecord-recordSlack)))
	}
	if b.total.left <= 0 {
		return b.exhausted()
	}
	p = p[:min(int64(len(p)), room, b.total.left)]
	n, err := b.r.Read(p)
	b.read += int64(n)
	b.total.left -= int64(n)
	if err != nil && !errors.Is(err, io.EOF) {
		b.err = err
	}
	return n, err
}
```

**逐行看 `budgetReader.Read`：**
- **`room := b.maxRecord - (b.read - b.boundary)`**：精确追踪当前这条记录已经读了多少字节；每成功解析完一条记录，上层调用 `b.mark(offset)` 把 `boundary` 往前推。
- **`p = p[:min(int64(len(p)), room, b.total.left)]`**：把传给底层 `b.r.Read` 的切片长度截断到“三者最小值”，绝不多读哪怕 1 字节！
- **`b.total.left <= 0` 时调用 `b.exhausted()`**：`exhausted()` 会额外试探 1 字节——如果底层刚好 `io.EOF`（解压大小恰好等于预算），正常放行；只有真的还有多余字节才报超限错误。

## 4.3 两遍流式扫描的类型格合并：`join`（`filesource/schema.go`）

上传 CSV/JSON 时，第一遍 `Scan` 扫过所有分片，把同名列在不同行推断出的类型按最小上界（Type Lattice）合并；第二遍 `Schema.Rows(ctx)` 用 Go `iter.Seq2` 惰性流式转写成 `rows.jsonl.gz` 并以 S3 `IfNoneMatch: "*"`（`PutOnce`）不可变写入。

在 `backend/filesource/schema.go` 实现类型格核心函数 `join`：

<!-- implement: filesource-join -->

```go
func join(a, b Type) Type {
	switch {
	case a == b:
		return a
	case a == TypeNull:
		return b
	case b == TypeNull:
		return a
	case a == TypeJSON || b == TypeJSON:
		return TypeJSON
	case numeric(a) && numeric(b):
		return TypeFloat
	case a == TypeDate && b == TypeTimestamp, a == TypeTimestamp && b == TypeDate:
		return TypeTimestamp
	}
	return TypeString
}
```

**逐行看 `join`：**
- **`TypeNull` 是底元**：第 1 行是空值、第 2 行是 `integer`，合并结果依然是 `integer`。
- **`numeric(a) && numeric(b)` → `TypeFloat`**：整数和浮点（或 decimal）混排自动拓宽到浮点，避免报错。
- **`TypeDate` + `TypeTimestamp` → `TypeTimestamp`**：日期与带时间戳的日期混排统一升为时间戳。
- **任意不兼容组合（如 `boolean` 与 `integer`）兜底退化为 `TypeString`**，保证真实脏数据永远不会因为某一行格式异常而导致整表导入失败。

## 4.4 字节保长的 MDX 代码脱敏（`document/mdx.go`）

用户上传 `.mdx` 文档时，顶层 `import`/`export` 语句和行内 `{expr}` JSX 表达式会干扰 LLM 抽取；但绝不能把它们删掉，否则字符偏移全乱！

本项目的做法是把原字节 `bytes.Clone(src)` 一份，跳过 YAML frontmatter、围栏代码块（```` ``` ````）和行内代码（`` `...` ``），把其余顶层 ESM 块和 `{...}` 表达式**逐字节覆盖成等长空格 `' '`（保留 `\r`、`\n` 换行符）**！

在 `backend/document/mdx.go` 实现 `BlankMDX` 与 `(*mdxBlanker).run`：

<!-- implement: document-BlankMDX -->

```go
func BlankMDX(src []byte) []byte {
	b := mdxBlanker{src: src, out: bytes.Clone(src), closers: codeCloses(src)}
	b.run()
	return b.out
}
```

<!-- implement: document-mdxBlanker-run -->

```go
func (b *mdxBlanker) run() {
	pos := b.frontmatter()
	inParagraph := false
	for pos < len(b.src) {
		end := lineEnd(b.src, pos)
		line := b.src[pos:end]
		switch fence := fenceOpen(line); {
		case fence != nil:
			pos, inParagraph = b.skipFence(pos, fence), false
		case len(bytes.TrimSpace(line)) == 0:
			pos, inParagraph = next(b.src, end), false
		case !inParagraph && esmStart(line):
			pos = b.blankESM(pos)
		default:
			pos, inParagraph = b.line(pos), true
		}
	}
}
```

**逐行看 `BlankMDX` 与 `run`：**
- **`closers: codeCloses(src)`**：提前线性扫描一遍预处理好反引号代码跨度（`` `...` ``、``` ``...`` ```）的配对表，防止面对一万个未闭合反引号构造出 $O(n^2)$ 拒绝服务攻击！
- **`!inParagraph && esmStart(line)`**：按 MDX 规范，只有不在普通段落中间的顶层 `import ` / `export ` 才是 ESM 代码块；正文中如果刚好有一行以 `"import "` 开头（属于一段文字的续行），`inParagraph == true` 会保护它不被误抹！

## 4.5 进程隔离的 WASM PDFium 提取：`PDFs.Text`（`document/read/pdf.go`）

在 Go 进程内用 **WebAssembly 版 PDFium（`go-pdfium` + `wazero`）** 提取 PDF 文本，零 CGO、每个 PDF 独占一个 512 MiB 硬顶的 WASM 实例，用完立刻销毁！

在 `backend/document/read/pdf.go` 实现 `(*PDFs).Text`：

<!-- implement: pdf-Text -->

```go
func (p *PDFs) Text(ctx context.Context, data []byte) (text string, pages int, bad *model.FoundryFileUnreadable, err error) {
	// The pool hands out an idle instance whatever ctx, and AfterFunc kills
	// it in a goroutine of its own, which a short read can outrun: an ended
	// ctx starts no PDFium at all.
	if err := ctx.Err(); err != nil {
		return "", 0, nil, err
	}
	instance, err := p.PDFium.instance(ctx)
	if err != nil {
		return "", 0, nil, err
	}
	// Killing the instance interrupts PDFium mid-call; closing it otherwise
	// throws it away all the same, since instances are never reused.
	stop := context.AfterFunc(ctx, func() { _ = instance.Kill() })
	defer func() {
		if stop() {
			_ = instance.Close() // best-effort: the instance is dropped either way
		}
	}()
	fail := func(code model.FoundryFileReadErrorCode, format string, args ...any) (string, int, *model.FoundryFileUnreadable, error) {
		if ctx.Err() != nil {
			return "", 0, nil, ctx.Err()
		}
		bad := unreadable(code, format, args...)
		return "", 0, &bad, nil
	}
	opened, err := instance.OpenDocument(&requests.OpenDocument{File: &data})
	switch {
	case errors.Is(err, pdfiumerrors.ErrPassword), errors.Is(err, pdfiumerrors.ErrSecurity):
		return fail(model.FoundryFileReadUnsupported, "the PDF is encrypted; upload it without a password")
	case err != nil:
		return fail(model.FoundryFileReadUnsupported, "the file is damaged or is not a PDF")
	}
	count, err := instance.FPDF_GetPageCount(&requests.FPDF_GetPageCount{Document: opened.Document})
	switch {
	case err != nil:
		return fail(model.FoundryFileReadUnsupported, "the PDF's pages could not be read; it may be damaged")
	case count.PageCount == 0:
		return fail(model.FoundryFileReadUnsupported, "the PDF has no pages")
	case count.PageCount > p.Limits.MaxPages:
		return fail(model.FoundryFileReadTooLarge, "the PDF has %d pages; Helix reads PDFs of up to %d", count.PageCount, p.Limits.MaxPages)
	}
	// A page's text is read whole with FPDFText_GetText, which decodes
	// UTF-16: go-pdfium's GetPageText reads it a code unit at a time, so a
	// character outside the BMP (an emoji, rarer CJK) would come out as two
	// U+FFFD.
	pageText := func(i int) (string, error) {
		textPage, err := instance.FPDFText_LoadPage(&requests.FPDFText_LoadPage{
			Page: requests.Page{ByIndex: &requests.PageByIndex{Document: opened.Document, Index: i}}})
		if err != nil {
			return "", err
		}
		defer func() { _, _ = instance.FPDFText_ClosePage(&requests.FPDFText_ClosePage{TextPage: textPage.TextPage}) }()
		chars, err := instance.FPDFText_CountChars(&requests.FPDFText_CountChars{TextPage: textPage.TextPage})
		if err != nil {
			return "", err
		}
		text, err := instance.FPDFText_GetText(&requests.FPDFText_GetText{TextPage: textPage.TextPage, Count: chars.Count})
		if err != nil {
			return "", err
		}
		return text.Text, nil
	}
	var out strings.Builder
	hasText := false
	for i := range count.PageCount {
		page, err := pageText(i)
		if err != nil {
			return fail(model.FoundryFileReadUnsupported, "page %d of the PDF could not be read: it is damaged or too complex", i+1)
		}
		if i > 0 {
			out.WriteByte('\f')
		}
		normalized := normalizePage(page)
		hasText = hasText || normalized != ""
		out.WriteString(normalized)
		if int64(out.Len()) > p.Limits.MaxTextBytes {
			return fail(model.FoundryFileReadTooLarge, "the PDF's text is more than %d KiB, which is as much of a document as Helix reads",
				p.Limits.MaxTextBytes>>10)
		}
	}
	if !hasText {
		return fail(model.FoundryFileReadUnsupported, ScannedPDF)
	}
	return out.String(), count.PageCount, nil, nil
}
```

**逐行看 `PDFs.Text`（三个教科书级真实细节）：**
1. **`stop := context.AfterFunc(ctx, func() { _ = instance.Kill() })`**：如果 PDFium 在 WASM 里陷入病态渲染死循环，一旦 `ctx` 超时立刻在独立 goroutine 调用 `instance.Kill()` 强行终止 WASM 执行；且若 `ctx` 已结束，开头直接返回，绝不启动实例。
2. **为什么不用高层的 `GetPageText`，而手调 `FPDFText_CountChars` + `FPDFText_GetText`？** 看注释就知道血泪史：`go-pdfium` 的 `GetPageText` 是按单个 UTF-16 码元逐个读的，遇到超出 BMP 的字符（Emoji 或罕见 CJK 汉字代理对）会全部碎成两个 `U+FFFD` 乱码！整页一次性调 `FPDFText_GetText` 才能正确解码 UTF-16 代理对！
3. **`out.WriteByte('\f')` + `if !hasText { return fail(..., ScannedPDF) }`**：页间用标准换页符 `\f`（`0x0c`）拼接，方便前端反算每条引文在 PDF 第几页；所有页都空时明确判定为无文本层的扫描件（`ScannedPDF`），绝不悄悄存一份空文本去浪费下游抽取！

### 走一遍：一份混合中文与代码的 `.mdx` 客户纪要

```text
原始 MDX（长度 66 字节）：
import Note from './Note'\nNorthwind 承诺 {5000} 美元抵扣。
经 BlankMDX 后（长度仍是 66 字节！）：
                         \nNorthwind 承诺        美元抵扣。
```
- Agent 读到干净文本，不会把 `import Note` 抽成实体；
- 报出的引文偏移区间精确落在 `"Northwind"` 与 `"美元抵扣"` 上，回到原始 `.mdx` 1 字节不偏！

## 4.6 本章验收

```bash
cd "$LEARN/backend"
go build ./...
go test ./filesource -run 'TestBudget|TestSchema|TestLayout'
go test ./document -run 'TestBlankMDX'
go test ./document/read -run 'TestPDF'
python3 "$UPSTREAM/guide/tools/steps.py" check 04 "$LEARN"
```

看到 `filesource`（含预算与类型格测试）、`document`（含 `BlankMDX` 保长测试）和 `document/read`（含真实 WASM PDFium 提取测试）全部通过，且 `steps.py check 04 "$LEARN"` 匹配，第 4 章验收完成！

**新的症状出现了**：现在多源同步表和非结构化文档都已经变成干净可靠的 S3 输入，但它们仍是各自为政的物理字段。业务怎么精确定义实体（有主键 vs 按名称）、强类型属性、关系、Datalog 规则与约束、表映射、文档抽取路由，并安全管理不可变版本？第 5 章，我们进入 **Ontology 建模全解**！
