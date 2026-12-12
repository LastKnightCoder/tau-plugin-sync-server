# Tau 实时同步服务

将自己的电脑和手机连接到同一个对象存储服务，通过 WebSocket 通知及时同步。服务端只保存对象字节、变更索引和通知，不解释业务事件、不执行合并；合并与完整性检查由 Tau 完成。手机仅在前台保持连接，回到前台会补齐后台期间的修改。

## 1. 部署服务端

两种方式使用相同的 HTTP / WebSocket 协议，客户端填写相应的服务器地址即可：

- **方式一：Docker / Go 自有服务器（`server/`）**：按下文启动，持久状态保存在自己的磁盘。
- **方式二：Cloudflare Workers + R2 自定义域名（`cloudflare/`）**：按 [Cloudflare 部署指南](cloudflare/README.md) 的五步配置域名、R2 和 Secret；无需自备服务器，SQLite Durable Object 管理索引和实时连接。

### 方式一：Docker / Go 自有服务器

先准备独立随机令牌，并保存到只有自己能读取的 `.env`。令牌只授权配置中的空间，不要与其他服务共用。

```sh
cp .env.example .env
chmod 600 .env
openssl rand -hex 32
```

把生成的值填入 `.env` 的 `TAU_SYNC_TOKEN`，然后选择以下一种方式启动。

#### Docker

需要 Docker Engine 与 Compose 插件。仓库根目录执行：

```sh
docker compose up -d --build
curl --fail http://127.0.0.1:8080/healthz
curl --fail http://127.0.0.1:8080/readyz
```

数据保存在 `sync-data` 命名卷。容器以 UID 10001 运行，默认只映射宿主回环端口；反向代理可以连接该端口。停止用 `docker compose down`，保留卷；不要加 `-v`，否则会删除服务端数据。

#### 脚本

需要 Go 1.26 或支持自动下载该工具链的 Go 安装，不需要 Node 或 CGO：

```sh
./server/scripts/start.sh
```

脚本读取根目录 `.env`、编译独立二进制并以前台进程启动。`Ctrl-C` 或 `SIGTERM` 会关闭连接、排空 HTTP 请求并关闭索引。可由 systemd 等进程管理器运行此脚本；服务工作目录和数据目录必须可写。健康检查与 Docker 相同。

#### 公网 HTTPS/WSS

客户端只允许公网 HTTPS/WSS，HTTP/WS 仅用于本机回环测试。下面使用 Caddy 自动管理证书，替换为自己已解析的域名：

```caddyfile
sync.example.com {
    reverse_proxy 127.0.0.1:8080
}
```

Caddy 会处理 WebSocket 升级。若使用 Nginx，需要透传 `Upgrade` 与 `Connection`，并让代理空闲超时大于 `TAU_SYNC_IDLE_TIMEOUT`。不要记录请求体或 Authorization；不要把 Token 放入 URL、代理访问日志或命令行参数。

#### 空间与多令牌

`TAU_SYNC_NAMESPACE` 默认为 `default`。也可以设置 `TAU_SYNC_TOKENS` 为 JSON 映射，给不同令牌不同空间，例如每个成员使用独立令牌并共享同一空间。映射里的每个真实令牌都至少 32 字符；使用多个令牌时清空不需要的 `TAU_SYNC_TOKEN`。撤销令牌后重启服务，旧连接会断开并重新鉴权。

完整配置项及默认值见 [.env.example](.env.example)。变更日志保留期默认 168 小时，过期游标会要求客户端完整核对，不删除当前对象。备份时保留整个数据目录，包括 SQLite 与 blobs；使用停机备份或具备 SQLite 一致性保证的快照，不能只复制正在写入的 `index.db`。失败／中断写入可能留下未引用字节，不能自行按文件时间删除 blobs。

### 方式二：Cloudflare Workers + R2 自定义域名

进入 [cloudflare/](cloudflare/README.md)，按指南部署独立 Worker。对象字节保存在私有 R2 桶，索引、变更日志和 WebSocket 连接由 SQLite Durable Object 管理；只需在 Tau 中改填 Worker 的自定义域名。该项目独立安装依赖、独立部署，不进入插件 ZIP，默认单对象上限为 96 MiB。切换服务不会自动迁移原有服务端数据。

## 2. 在 Tau 安装并配置插件

使用包含 `listChanges/watch` 宿主能力的 Tau 客户端。安装构建生成的 `tau.sync-server-0.1.0.zip`，或在开发机运行本地安装辅助脚本：

主仓库的普通资料库增量复制仍受独立发布门禁控制，部署本服务或安装插件不会绕过该门禁。未开放的客户端不能据此直接启用普通库实时合并；需要相应宿主能力与已允许的增量资料库登记入口。

```sh
pnpm install
pnpm build
pnpm install:local
```

在 Tau 插件管理中刷新列表并启用「实时同步服务」，在现有同步设置表单填写：

- 服务器地址：例如 `https://sync.example.com/`。
- 访问令牌：服务端 `.env` 中对应的令牌。
- 空间：填写已授权的空间，留空为 `default`。

其他设备填写同一服务地址与已授权空间，通过 Tau 的资料库配对流程加入同一库。仅填相同存储配置不会将两个不同来源的库强行合并。自动同步总开关关闭时不建立实时连接，仍可以手动立即同步；分钟档位控制定时兜底，实时信号与本机写入不等待该周期。

本地安装脚本遇到已存在的插件目录会拒绝覆盖，请先在 Tau 停用并备份旧目录。安装包仅包含插件 `main.js` 与 `manifest.json`，不包含 Go 代码、二进制、令牌或 `.env`；服务端由用户独立部署。

新增 SDK 类型尚未正式发行时，源码构建需要在仓库外副本中注入当前 Tau 工作区生成的 SDK tarball，再执行上述构建命令。仓库保留注册表依赖与可冻结安装的锁文件，不提交本机 tarball 路径。已有构建 ZIP 的安装不需要 Node；服务端运行始终独立于 SDK 与 Node。

## 开发与协议

协议、错误码和游标恢复见 [protocol-v1.md](docs/protocol-v1.md)。四个可替换端口为 `BlobStore`、`MetadataIndex`、`Notifier`、`Authenticator`；默认分别使用本地原子文件、纯 Go SQLite WAL、进程内有界通知和静态令牌。扩展 Redis/NATS 或外部对象存储时仍须保留先耐久保存再通知、范围鉴权和重连补拉契约，不把业务规则移入服务端。

```sh
pnpm check
pnpm test
pnpm build
cd server
go test -race ./...
CGO_ENABLED=0 go build ./cmd/tau-sync-server
```

插件测试会编译并运行真实 Go 服务，使用临时数据目录和随机本机端口。未发布 SDK 的作者验证按 Tau 主仓库规范在仓库外副本注入本地 SDK tarball，不提交本机路径或冒充 npm 已发布包。

双引擎验收需要已构建原生 SQLite 复制端口的 Tau 工作区：设置 `TAU_WORKSPACE` 为该工作区绝对路径，执行 `pnpm test:e2e`。它使用真实插件、桌面消息桥、WS 网络服务、两个独立复制引擎及真实 Go 服务，核验秒级传播、乱序与并发、断线补偿、大字段和对象删除；全部数据放在临时目录。
