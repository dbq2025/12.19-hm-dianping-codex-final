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
   Set-Location hm-dianping
   mvn spring-boot:run
   ```

3. 将自行准备的 `nginx.exe` 放在 `hmdp-nginx` 下。在仓库根目录另开终端，运行 `.\hmdp-nginx\start-nginx.bat`，打开 [本地首页](http://127.0.0.1:8080/)。Nginx 将接口请求转发至 8081。结束后使用 `.\hmdp-nginx\stop-nginx.bat` 停止前端代理。

## 回归与已知限制

- 在仓库根目录用 PowerShell 7 运行 `.\regression\Test-Hmdp.ps1`。先按[回归说明](regression/README.md)配置 `-JavaHome` 和 `-MavenWork`。默认路径依赖旧开发机的 JDK 和离线缓存。脚本会创建隔离环境并在退出时清理本轮容器和卷。说明中的运行记录来自迁移前。
- 秒杀 Kafka 监听代码处于注释状态。拿到订单号后仍需核对 MySQL 落库和库存变化。登出尚未完成，图片上传路径沿用教学环境，部分人像未随仓库发布，页面可能缺图。
- 项目仅供本地开发。调试日志包含登录验证码，请勿公开运行日志或直接将开发环境暴露到公网。
