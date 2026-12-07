param(
    [string]$MinidisHost = "127.0.0.1",
    [int]$MinidisPort = 6380,
    [string]$RedisHost = "127.0.0.1",
    [int]$RedisPort = 6379,
    [int]$Clients = 64,
    [int]$OpsPerClient = 1500,
    [int]$Pipeline = 16
)

$ErrorActionPreference = "Stop"

Write-Host "[1/3] Packaging Minidis JAR..." -ForegroundColor Cyan
mvn -q -DskipTests package

Write-Host "[2/3] Running Minidis 3-Way Engine Benchmark (Virtual Threads vs NIO Event Loop vs Platform Pool)..." -ForegroundColor Cyan
java -cp target/minidis-1.0-SNAPSHOT.jar com.you.minidis.benchmark.BenchmarkClient --compare-engines $Clients $OpsPerClient $Pipeline

Write-Host "[3/3] Checking for live Original Redis at ${RedisHost}:${RedisPort}..." -ForegroundColor Cyan
$tcp = New-Object System.Net.Sockets.TcpClient
try {
    $iar = $tcp.BeginConnect($RedisHost, $RedisPort, $null, $null)
    if ($iar.AsyncWaitHandle.WaitOne(500, $false) -and $tcp.Connected) {
        $tcp.Close()
        Write-Host "Original Redis detected! Running live head-to-head benchmark..." -ForegroundColor Green
        java -cp target/minidis-1.0-SNAPSHOT.jar com.you.minidis.benchmark.BenchmarkClient --compare-redis $MinidisHost $MinidisPort $RedisHost $RedisPort $Clients $OpsPerClient $Pipeline
    } else {
        $tcp.Close()
        Write-Host "Original Redis is not running at ${RedisHost}:${RedisPort}." -ForegroundColor Yellow
        Write-Host "Run 'docker compose up -d' to spin up Minidis + Redis 7 side-by-side, then re-run this script." -ForegroundColor Yellow
    }
} catch {
    Write-Host "Original Redis is not running at ${RedisHost}:${RedisPort}." -ForegroundColor Yellow
    Write-Host "Run 'docker compose up -d' to spin up Minidis + Redis 7 side-by-side, then re-run this script." -ForegroundColor Yellow
}
