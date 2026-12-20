# 黑马点评 · Java 后端二次开发

本项目从黑马点评教学项目的博主改造版迁移而来，用于学习后端业务实现、复现问题和验证个人改造。标签 `baseline-v1` 记录迁移起点，包含迁移前已有的修复和回归工具。后续通过提交差异、问题复现步骤和实际测试结果说明个人贡献。

## 项目结构

| 位置 | 内容 |
| --- | --- |
| [hm-dianping](hm-dianping/) | JDK 8、Spring Boot 2.3.12、MyBatis-Plus、Redis、Redisson、Lua、Caffeine 和 Spring Kafka |
| [compose.yaml](compose.yaml) | MySQL 8.0.34、Redis 7.2、Kafka 3.9.2 的本地环境 |
| [hmdp-nginx](hmdp-nginx/) | 静态页面、Nginx 配置和 Windows 启停脚本 |
| [regression](regression/) | PowerShell 7 回归入口与隔离环境配置 |

## 本地启动参考（Windows PowerShell）

准备 JDK 8、Maven、Docker Compose 和 Windows 版 Nginx。以下步骤针对本地开发，迁移基线只做了静态检查。

1. 在仓库根目录将 `.env.example` 复制为 `.env`，设置两个不同的本地密码。已有配置请保留。执行 `docker compose up -d`，用 `docker compose ps` 检查依赖状态。新建空 MySQL 数据卷时会导入[初始化 SQL](hm-dianping/src/main/resources/db/hmdp.sql)，其中含删表语句，勿在已有业务库执行。
2. 后端默认连接本机 3306 并使用 root。Compose 映射到 3307，应用用户为 hmdp。Compose 的环境文件不会自动传给本机 Maven。请在同一个 PowerShell 窗口执行以下命令，提示输入时填写 `.env` 中的 `MYSQL_PASSWORD`。

   ```powershell
   $env:SPRING_DATASOURCE_URL = 'jdbc:mysql://127.0.0.1:3307/hmdp?useSSL=false&serverTimezone=UTC&allowPublicKeyRetrieval=true'
   $env:SPRING_DATASOURCE_USERNAME = 'hmdp'
   $env:SPRING_DATASOURCE_PASSWORD = [System.Net.NetworkCredential]::new('', (Read-Host 'MYSQL_PASSWORD' -AsSecureString)).Password
   # 仅在本机演示时开启验证码登录，不发送真实短信
   $env:HMDP_DEMO_ENABLED = 'true'
   $env:SERVER_ADDRESS = '127.0.0.1'
   Set-Location hm-dianping
   mvn spring-boot:run
   ```

3. 将自行准备的 `nginx.exe` 放在 `hmdp-nginx` 下。在仓库根目录另开终端，运行 `.\hmdp-nginx\start-nginx.bat`，打开 [本地首页](http://127.0.0.1:8080/)。Nginx 将接口请求转发至 8081。结束后使用 `.\hmdp-nginx\stop-nginx.bat` 停止前端代理。

## T08 商户发券与普通购买

新 Compose 卷按顺序执行 [T08 增量脚本](hm-dianping/src/main/resources/db/t08-migrate.sql)。旧卷升级前先备份，检查订单表字段、索引与历史订单关联。脚本不回填历史价格，不要重跑初始化脚本。未升级时普通购买、订单列表及详情无法正常使用。

绑定后从个人主页进入商户管理，选择门店发布普通券或秒杀券。表单金额单位为元，接口单位为整数分。下架保留已建订单。秒杀需按 V1 配置开启消费。普通券同步创建待付款订单，同一账号和请求号重试返回原单。支付仍待 T09。详见 [T08 任务记录](docs/T08-商户发券与普通购买.md)。

## T07 登录与门店权限

- 默认关闭演示取码。按上面配置启动后，在登录页点击发送，另开终端从仓库根目录执行 `docker compose exec redis redis-cli GET login:code:13890000990`，号码换成本次使用的虚构演示号码。验证码两分钟内一次有效，重发间隔 60 秒。会话空闲 30 分钟过期，可用 `HMDP_SESSION_MINUTES` 调整。退出只注销当前会话。
- 新建 Compose 空卷会自动执行 [T07 增量 SQL](hm-dianping/src/main/resources/db/t07-migrate.sql)。旧卷需单独核对并应用该脚本，禁止重跑全量初始化。脚本不分配商户权限。已授权的演示账号按实际用户和门店 ID 预绑定到 `tb_shop_merchant(user_id,shop_id)`，未绑定时改店、发券均返回 403。V1 的 T02/T03 迁移要求不变。
- 从后端目录启动时，上传默认落在 `../hmdp-nginx/html/hmdp/imgs/blogs`。如设置 `HMDP_UPLOAD_ROOT`，同时配置 Nginx 的 /imgs/blogs/ 映射。仅允许删除自己未发布的图片。旧图片不自动认领。

## 回归与已知限制

- 在仓库根目录用 PowerShell 7 运行 `.\regression\Test-Hmdp.ps1`。先按[回归说明](regression/README.md)配置 `-JavaHome` 和 `-MavenWork`。默认路径依赖旧开发机的 JDK 和离线缓存。脚本会创建隔离环境并在退出时清理本轮容器和卷。说明中的运行记录来自迁移前。
- 秒杀消费和自动恢复默认关闭，拿到受理单号后仍需核对 MySQL 落库和库存。
- 项目仅供本地开发，勿公开运行日志或直接将演示环境暴露到公网。
