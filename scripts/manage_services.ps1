<#
.SYNOPSIS
    hmall 本地 6 个微服务轻量启停与状态管理脚本（Windows PowerShell 5.1）。
    支持全量启停或通过 -Services 指定单个服务（便于 Stage 3 故障注入演练）。
.EXAMPLE
    .\manage_services.ps1 -Action start
    .\manage_services.ps1 -Action status
    .\manage_services.ps1 -Action stop -Services item
    .\manage_services.ps1 -Action stop
#>
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("start", "stop", "status")]
    [string]$Action,

    [string[]]$Services = @("user", "item", "cart", "trade", "pay", "gateway"),

    [string]$JavaExe = "D:\Developer_tools\jdk-17\bin\java.exe",

    [string]$RepoRoot = "d:\javacode\hmall",

    [string]$NacosUrl = "http://192.168.37.129:8848",

    [int]$WaitSeconds = 90
)

$ErrorActionPreference = "Stop"

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$ProjectRoot = Split-Path -Parent $ScriptDir
$LogDir = Join-Path $ProjectRoot "logs"
$PidFile = Join-Path $LogDir "service_pids.json"

New-Item -ItemType Directory -Force -Path $LogDir | Out-Null

# 定义 6 个微服务启动元信息
$ServiceDefs = @{
    user = @{
        Name      = "user-service"
        Port      = 8084
        Jar       = Join-Path $RepoRoot "user-service\target\user-service.jar"
        Profile   = "local"
        UsesSeata = $false
    }
    item = @{
        Name      = "item-service"
        Port      = 8081
        Jar       = Join-Path $RepoRoot "item-service\target\item-service.jar"
        Profile   = "local"
        UsesSeata = $true
    }
    cart = @{
        Name      = "cart-service"
        Port      = 8082
        Jar       = Join-Path $RepoRoot "cart-service\target\cart-service.jar"
        Profile   = "local"
        UsesSeata = $true
    }
    trade = @{
        Name      = "trade-service"
        Port      = 8085
        Jar       = Join-Path $RepoRoot "trade-service\target\trade-service.jar"
        Profile   = "local"
        UsesSeata = $true
    }
    pay = @{
        Name      = "pay-service"
        Port      = 8086
        Jar       = Join-Path $RepoRoot "pay-service\target\pay-service.jar"
        Profile   = "local"
        UsesSeata = $false
    }
    gateway = @{
        Name      = "gateway"
        Port      = 8080
        Jar       = Join-Path $RepoRoot "hm-gateway\target\hm-gateway.jar"
        Profile   = ""
        UsesSeata = $false
    }
}

function Test-LocalPort([int]$Port) {
    $client = New-Object System.Net.Sockets.TcpClient
    try {
        $ar = $client.BeginConnect("127.0.0.1", $Port, $null, $null)
        $ok = $ar.AsyncWaitHandle.WaitOne(500, $false)
        if ($ok) { $client.EndConnect($ar); return $true }
        return $false
    } catch {
        return $false
    } finally {
        $client.Close()
    }
}

function Test-SeataOnline {
    try {
        $url = "$NacosUrl/nacos/v1/ns/instance/list?serviceName=seata-server"
        $resp = Invoke-WebRequest -Uri $url -UseBasicParsing -TimeoutSec 3
        $json = $resp.Content | ConvertFrom-Json
        return ($json.hosts -and $json.hosts.Count -gt 0)
    } catch {
        return $false
    }
}

function Load-PidMap {
    $map = @{}
    if (Test-Path $PidFile) {
        try {
            $raw = Get-Content $PidFile -Raw -Encoding UTF8 | ConvertFrom-Json
            foreach ($prop in $raw.PSObject.Properties) {
                $map[$prop.Name] = [int]$prop.Value
            }
        } catch {
            $map = @{}
        }
    }
    return $map
}

function Save-PidMap([hashtable]$Map) {
    $Map | ConvertTo-Json | Set-Content -Path $PidFile -Encoding UTF8
}

function Get-NacosInstanceCount([string]$ServiceName) {
    try {
        $url = "$NacosUrl/nacos/v1/ns/instance/list?serviceName=$ServiceName&healthyOnly=true"
        $resp = Invoke-WebRequest -Uri $url -UseBasicParsing -TimeoutSec 3
        $json = $resp.Content | ConvertFrom-Json
        if ($json.hosts) { return $json.hosts.Count }
        return 0
    } catch {
        return -1
    }
}

if ($Action -eq "status") {
    $pidMap = Load-PidMap
    Write-Host "=== hmall 微服务状态 ==="
    foreach ($key in $Services) {
        $def = $ServiceDefs[$key]
        if (-not $def) { Write-Warning "未知服务名: $key"; continue }
        $portUp = Test-LocalPort $def.Port
        $nacosCnt = Get-NacosInstanceCount $def.Name
        $pidText = if ($pidMap.ContainsKey($key)) { $pidMap[$key] } else { "-" }
        $status = if ($portUp) { "[UP]" } else { "[DOWN]" }
        Write-Host ("  {0,-6} {1,-14} port={2} pid={3} nacos_healthy={4}" -f $status, $def.Name, $def.Port, $pidText, $nacosCnt)
    }
    exit 0
}

if ($Action -eq "stop") {
    $pidMap = Load-PidMap
    foreach ($key in $Services) {
        $def = $ServiceDefs[$key]
        if (-not $def) { Write-Warning "未知服务名: $key"; continue }
        $stopped = $false
        if ($pidMap.ContainsKey($key)) {
            $procId = $pidMap[$key]
            $proc = Get-Process -Id $procId -ErrorAction SilentlyContinue
            if ($proc) {
                Stop-Process -Id $procId -Force -ErrorAction SilentlyContinue
                Write-Host "[STOPPED] $($def.Name) (PID=$procId)"
                $stopped = $true
            }
            $pidMap.Remove($key)
        }
        # 兜底检查端口占用进程
        $conn = Get-NetTCPConnection -LocalPort $def.Port -State Listen -ErrorAction SilentlyContinue | Select-Object -First 1
        if ($conn) {
            Stop-Process -Id $conn.OwningProcess -Force -ErrorAction SilentlyContinue
            Write-Host "[STOPPED] $($def.Name) by port $($def.Port) (PID=$($conn.OwningProcess))"
            $stopped = $true
        }
        if (-not $stopped) {
            Write-Host "[SKIP] $($def.Name) 未在运行"
        }
    }
    Save-PidMap $pidMap
    exit 0
}

if ($Action -eq "start") {
    if (-not (Test-Path $JavaExe)) {
        throw "未找到 JDK17: $JavaExe"
    }

    $seataOnline = Test-SeataOnline
    if ($seataOnline) {
        Write-Host "[INFO] 检测到 Nacos 中 seata-server 在线，正常启用 Seata。"
    } else {
        Write-Host "[WARN] 未检测到在线的 seata-server 实例，将为 item/cart/trade 临时附加 --seata.enabled=false（不改源码）。"
    }

    $pidMap = Load-PidMap
    foreach ($key in $Services) {
        $def = $ServiceDefs[$key]
        if (-not $def) { Write-Warning "未知服务名: $key"; continue }
        if (-not (Test-Path $def.Jar)) {
            throw "未找到 JAR 包: $($def.Jar)，请先执行 mvn package"
        }
        if (Test-LocalPort $def.Port) {
            Write-Host "[SKIP] $($def.Name) 已在监听端口 $($def.Port)"
            continue
        }

        $jvmArgs = @(
            "-Xms128m",
            "-Xmx256m",
            "--add-opens=java.base/java.lang=ALL-UNNAMED",
            "--add-opens=java.base/java.util=ALL-UNNAMED",
            "-jar",
            $def.Jar
        )
        if ($def.Profile -ne "") {
            $jvmArgs += "--spring.profiles.active=$($def.Profile)"
        }
        if ($def.UsesSeata -and (-not $seataOnline)) {
            $jvmArgs += "--seata.enabled=false"
        }

        $outLog = Join-Path $LogDir "svc_$key.out.log"
        $errLog = Join-Path $LogDir "svc_$key.err.log"
        if (Test-Path $outLog) { Remove-Item $outLog -Force -ErrorAction SilentlyContinue }
        if (Test-Path $errLog) { Remove-Item $errLog -Force -ErrorAction SilentlyContinue }

        $proc = Start-Process -FilePath $JavaExe `
            -ArgumentList $jvmArgs `
            -WorkingDirectory $RepoRoot `
            -RedirectStandardOutput $outLog `
            -RedirectStandardError $errLog `
            -WindowStyle Hidden `
            -PassThru

        $pidMap[$key] = $proc.Id
        Write-Host "[LAUNCH] $($def.Name) PID=$($proc.Id) port=$($def.Port)"
    }
    Save-PidMap $pidMap

    # 轮询等待所有目标端口就绪及 Nacos 健康实例注册完成
    $deadline = (Get-Date).AddSeconds($WaitSeconds)
    while ((Get-Date) -lt $deadline) {
        $allReady = $true
        foreach ($key in $Services) {
            $def = $ServiceDefs[$key]
            $portUp = Test-LocalPort $def.Port
            $nacosCnt = Get-NacosInstanceCount $def.Name
            if (-not $portUp -or $nacosCnt -lt 1) {
                $allReady = $false
                break
            }
        }
        if ($allReady) {
            break
        }
        Start-Sleep -Seconds 2
    }

    Write-Host "`n=== 启动结果核查 ==="
    $failed = $false
    foreach ($key in $Services) {
        $def = $ServiceDefs[$key]
        $portUp = Test-LocalPort $def.Port
        $nacosCnt = Get-NacosInstanceCount $def.Name
        if ($portUp -and $nacosCnt -ge 1) {
            Write-Host ("  [OK]   {0,-14} port={1} nacos_healthy={2}" -f $def.Name, $def.Port, $nacosCnt)
        } else {
            Write-Host ("  [FAIL] {0,-14} port_up={1} nacos_healthy={2} (请检查 logs\svc_{3}.err.log)" -f $def.Name, $portUp, $nacosCnt, $key)
            $failed = $true
        }
    }
    if ($failed) {
        exit 1
    }
    exit 0
}
