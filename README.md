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

在插件中心安装「实时同步服务」，再按[插件使用说明](docs/plugin.md)配置各台设备。插件包包含客户端插件、使用说明、更新日志和许可文件。服务端需要单独部署。

## 开发与协议

在开发版 Tau 中测试插件时，运行 `pnpm install --frozen-lockfile`、`pnpm build` 和 `pnpm install:local`。安装脚本会拒绝覆盖已有插件目录，请先停用并备份旧目录。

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
