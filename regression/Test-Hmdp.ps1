param(
    [switch]$Serve,
    [switch]$Browser,
    [switch]$CacheOnly,
    [switch]$Benchmark,
    [switch]$Demo,
    [string]$JavaHome = 'E:\develop\jdk8\jdk8u502-b07',
    [string]$MavenWork
)

$ErrorActionPreference = 'Stop'
$workspace = Split-Path -Parent $PSScriptRoot
$backend = Join-Path $workspace 'hm-dianping'
if (!$MavenWork) {
    $MavenWork = Join-Path $backend 'target/compile-verification-20261129-154506-337'
}
$MavenWork = (Resolve-Path -LiteralPath $MavenWork).Path
$settings = Join-Path $MavenWork 'settings-https.xml'
$mavenRepository = Join-Path $MavenWork 'maven-repository'
foreach ($path in @($settings, $mavenRepository, (Join-Path $JavaHome 'bin/java.exe'))) {
    if (!(Test-Path -LiteralPath $path)) { throw "Missing JDK 8 or Maven cache path: $path" }
}

$ports = netstat -ano -p TCP | Select-String ':(13307|16379|19092|18081|18080|18082)\s+\S+\s+LISTENING'
if ($ports) { throw "A regression port is already in use. $ports" }

$runId = (Get-Date -Format 'yyyyMMddHHmmssfff') + "-$PID"
$project = "hmdp-regression-$runId"
$runDirectory = Join-Path $backend "target/regression/$runId"
New-Item -ItemType Directory -Path $runDirectory, (Join-Path $runDirectory 'tmp') | Out-Null
$envFile = Join-Path $runDirectory 'test.env'
@('MYSQL_ROOT_PASSWORD=regression-local-root', 'MYSQL_PASSWORD=regression-local-only') |
    Set-Content -LiteralPath $envFile -Encoding ascii
$compose = @('compose', '-p', $project, '--env-file', $envFile,
    '-f', (Join-Path $workspace 'compose.yaml'), '-f', (Join-Path $PSScriptRoot 'compose.yaml'))

if (@($Browser, $Serve, $CacheOnly, $Benchmark).Where({ $_ }).Count -gt 1) { throw 'Choose Serve, Browser, CacheOnly, or Benchmark' }
if ($Demo -and !$Serve) { throw 'Demo requires Serve' }
$testEnvironment = @{
    HMDP_BROWSER_TEST = $(if ($Browser) { '1' } else { '0' })
    HMDP_BENCHMARK = $(if ($Benchmark) { '1' } else { '0' })
    HMDP_REGRESSION_DEMO = $(if ($Demo) { '1' } else { '0' })
    HMDP_CACHE_ONLY = $(if ($CacheOnly) { '1' } else { '0' })
    JAVA_HOME = $JavaHome
    Path = "$(Join-Path $JavaHome 'bin');$env:Path"
    TEMP = Join-Path $runDirectory 'tmp'
    TMP = Join-Path $runDirectory 'tmp'
    JAVA_TOOL_OPTIONS = '-XX:-UsePerfData'
    MYSQL_ROOT_PASSWORD = 'regression-local-root'
    MYSQL_PASSWORD = 'regression-local-only'
    HMDP_REGRESSION_PROJECT = $project
    HMDP_REGRESSION_RUN_DIR = $runDirectory
    HMDP_REGRESSION_MODE = $(if ($Serve) { 'serve' } else { 'test' })
}
$savedEnvironment = @{}
foreach ($name in $testEnvironment.Keys) {
    $savedEnvironment[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
    [Environment]::SetEnvironmentVariable($name, $testEnvironment[$name], 'Process')
}

$nginxStarted = $false
$composeStarted = $false
$nginx = Join-Path $workspace 'hmdp-nginx/nginx.exe'
$nginxPrefix = $runDirectory.Replace('\', '/') + '/'
$exitCode = 0
Push-Location -LiteralPath $backend
try {
    Write-Output "Regression project: $project"
    Write-Output "Run directory: $runDirectory"
    $classpathFile = Join-Path $runDirectory 'classpath.txt'
    & mvn -o -B -ntp -gs $settings "-Dmaven.repo.local=$mavenRepository" `
        test-compile org.apache.maven.plugins:maven-dependency-plugin:3.6.0:build-classpath `
        "-Dmdep.outputFile=$classpathFile" '-DincludeScope=test'
    if ($LASTEXITCODE -ne 0) { throw 'Could not compile the regression entry point' }
    $dependencies = (Get-Content -LiteralPath $classpathFile -Raw).Trim()
    $classpath = "target/test-classes;target/classes;$dependencies"

    docker @compose config --quiet
    if ($LASTEXITCODE -ne 0) { throw 'Invalid isolated Compose configuration' }
    $composeStarted = $true
    docker @compose up -d --pull never --wait --wait-timeout 100
    if ($LASTEXITCODE -ne 0) { throw 'Isolated dependency startup failed' }

    if ($Serve -or $Browser) {
        $frontend = (Join-Path $workspace 'hmdp-nginx/html/hmdp').Replace('\', '/')
        $mimeTypes = (Join-Path $workspace 'hmdp-nginx/conf/mime.types').Replace('\', '/')
        @"
worker_processes 1;
pid nginx.pid;
error_log nginx-error.log;
events { worker_connections 128; }
http {
    include "$mimeTypes";
    access_log off;
    client_max_body_size 3m;
    server {
        listen 127.0.0.1:18080;
        root "$frontend";
        location /imgs/blogs/ { alias "${nginxPrefix}imgs/blogs/"; }
        location / { index index.html; }
        location /api/ { proxy_pass http://127.0.0.1:18081/; }
    }
}
"@ | Set-Content -LiteralPath (Join-Path $runDirectory 'nginx.conf') -Encoding ascii
        New-Item -ItemType Directory -Path (Join-Path $runDirectory 'logs'), (Join-Path $runDirectory 'temp') | Out-Null
        & $nginx -p $nginxPrefix -c nginx.conf -t
        if ($LASTEXITCODE -ne 0) { throw 'Invalid regression Nginx configuration' }
        Start-Process -FilePath $nginx -WorkingDirectory $runDirectory -WindowStyle Hidden `
            -ArgumentList @('-p', ('"' + $nginxPrefix + '"'), '-c', 'nginx.conf')
        $nginxStarted = $true
        Write-Output 'Browser entry: http://127.0.0.1:18080/'
    }

    & (Join-Path $JavaHome 'bin/java.exe') '-Dfile.encoding=UTF-8' -cp $classpath com.hmdp.HmdpRegressionTest 2>&1 |
        Tee-Object -FilePath (Join-Path $runDirectory 'regression.log')
    $exitCode = $LASTEXITCODE
    if (!$Serve -and !$CacheOnly -and (Test-Path -LiteralPath (Join-Path $runDirectory 'regression.log'))) {
        & (Join-Path $PSScriptRoot 'Summarize-T13.ps1') -RunDirectory $runDirectory |
            Set-Content -LiteralPath (Join-Path $runDirectory 't13-summary.json') -Encoding utf8
        Write-Output "T13 observation summary: $(Join-Path $runDirectory 't13-summary.json')"
    }
    if ($Benchmark -and $exitCode -eq 0) {
        & (Join-Path $PSScriptRoot 'Summarize-T14.ps1') -RunDirectory $runDirectory |
            Set-Content -LiteralPath (Join-Path $runDirectory 't14-summary.json') -Encoding utf8
        Write-Output "T14 benchmark summary: $(Join-Path $runDirectory 't14-summary.json')"
    }
} finally {
    if ($nginxStarted) { & $nginx -p $nginxPrefix -c nginx.conf -s quit }
    if ($composeStarted) {
        # The generated project owns only this run's containers and seed-data volumes.
        docker @compose down --volumes
        if ($LASTEXITCODE -ne 0) { $exitCode = 1 }
    }
    Pop-Location
    if ($Browser) {
        $profilePath = Join-Path $runDirectory 'chrome'
        if (Test-Path -LiteralPath $profilePath) {
            $profileDir = Get-Item -LiteralPath $profilePath
            $expected = Join-Path $backend "target/regression/$runId/chrome"
            if ($profileDir.FullName -eq [IO.Path]::GetFullPath($expected) -and !$profileDir.LinkType) {
                Remove-Item -LiteralPath $profileDir.FullName -Recurse -Force
            }
        }
    }
    foreach ($name in $savedEnvironment.Keys) {
        [Environment]::SetEnvironmentVariable($name, $savedEnvironment[$name], 'Process')
    }
}
exit $exitCode
