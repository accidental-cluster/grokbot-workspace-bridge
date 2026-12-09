<#
.SYNOPSIS
  Local multi-agent hub -> Grok Bot webhook relay (Windows PowerShell 5.1, zero dependencies).
.DESCRIPTION
  Watches the local hub SSE stream (/api/v1/events/stream?agent_filter=grokbot) plus a ~60s inbox poll.
  For each NEW inbox item addressed to grokbot (not self-sent, not already dispatched, newer than the
  first-start baseline) it POSTs a signed JSON payload to the webhook. NO message content/summary is sent.
  It NEVER acks the inbox. Secret is read from .relay_secret and is never logged.
.PARAMETER ConfigPath Path to relay.config.json (default: ..\config\relay.config.json).
.PARAMETER TokenPath  Path to hub bearer token file (default: .\.token).
.PARAMETER SecretPath Path to HMAC shared secret file (default: .\.relay_secret).
.PARAMETER DryRun     Print what would be sent; no POST, no state writes.
.PARAMETER Once       One inbox sync, then exit.
.PARAMETER SendTest   Send one signed test payload (mentions=[]) and exit.
#>
param(
    [string]$ConfigPath = (Join-Path (Split-Path -Parent $PSScriptRoot) 'config\relay.config.json'),
    [string]$TokenPath  = (Join-Path $PSScriptRoot '.token'),
    [string]$SecretPath = (Join-Path $PSScriptRoot '.relay_secret'),
    [switch]$DryRun,
    [switch]$Once,
    [switch]$SendTest
)

$ErrorActionPreference = 'Stop'
try { $u8 = New-Object System.Text.UTF8Encoding($false); $OutputEncoding = $u8; [Console]::OutputEncoding = $u8 } catch {}
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12

$Root       = $PSScriptRoot
$LogPath    = Join-Path $Root 'relay.log'
$StatePath  = Join-Path $Root 'relay_state.json'
$Cfg        = [IO.File]::ReadAllText($ConfigPath, [Text.Encoding]::UTF8) | ConvertFrom-Json
$WebhookUrl = [string]$Cfg.webhook_url
$Agent      = [string]$Cfg.agent
$Hosts      = @($Cfg.hosts)
$Port       = [int]$Cfg.port
$CatchupSec = [int]$Cfg.catchup_sec
$CooldownSec= [int]$Cfg.cooldown_sec
$DebounceMs = [int]$Cfg.debounce_ms
$MaxHops    = [int]$Cfg.max_hops
$HopWindow  = [int]$Cfg.hop_window_sec
$LogMaxBytes= 1MB
$LogKeep    = 5
$Script:ActiveIdx = 0
$Script:Pending   = $false
$StartTime  = [DateTimeOffset]::Now

function Write-Log([string]$Msg) {
    $line = "[{0}] {1}" -f (Get-Date -Format 'yyyy-MM-dd HH:mm:ss'), $Msg
    try {
        if ((Test-Path -LiteralPath $LogPath) -and ((Get-Item -LiteralPath $LogPath).Length -gt $LogMaxBytes)) {
            for ($i = $LogKeep - 1; $i -ge 1; $i--) {
                $src = "$LogPath.$i"; $dst = "$LogPath." + ($i + 1)
                if (Test-Path -LiteralPath $src) { Move-Item -LiteralPath $src -Destination $dst -Force }
            }
            Move-Item -LiteralPath $LogPath -Destination "$LogPath.1" -Force
        }
        [IO.File]::AppendAllText($LogPath, $line + "`r`n", (New-Object Text.UTF8Encoding($false)))
    } catch {}
    Write-Host $line
}

# ---- secret / token (never logged) ----
function Read-Trimmed([string]$p) { ([IO.File]::ReadAllText($p, [Text.Encoding]::UTF8)).Trim("`r","`n"," ","`t") }
if (-not (Test-Path -LiteralPath $TokenPath))  { throw "hub token file not found: $TokenPath" }
$Script:Token = Read-Trimmed $TokenPath
if (-not $Script:Token) { throw "hub token empty" }
$Script:KeyBytes = $null
if (-not $DryRun) {
    if (-not (Test-Path -LiteralPath $SecretPath)) { throw "relay secret file not found: $SecretPath" }
    $sec = Read-Trimmed $SecretPath
    if (-not $sec) { throw "relay secret empty" }
    $Script:KeyBytes = [Text.Encoding]::UTF8.GetBytes($sec)
    $sec = $null
}

# ---- hub REST with multi-host failover ----
function Invoke-Hub([string]$ApiPath) {
    $err = $null
    for ($i = 0; $i -lt $Hosts.Count; $i++) {
        $idx = ($Script:ActiveIdx + $i) % $Hosts.Count
        $uri = "http://$($Hosts[$idx]):$Port$ApiPath"
        try {
            $r = Invoke-WebRequest -Uri $uri -Headers @{ Authorization = "Bearer $Script:Token"; Accept = 'application/json' } -UseBasicParsing -TimeoutSec 15
            $Script:ActiveIdx = $idx
            return ([Text.Encoding]::UTF8.GetString($r.RawContentStream.ToArray()) | ConvertFrom-Json)
        } catch { $err = $_.Exception.Message }
    }
    throw "hub unreachable: $err"
}

# ---- state ----
function New-State { @{ dispatched_ids = @(); last_dispatch_ts = 0.0; hops = @(); baseline_done = $false; baseline_max_id = 0 } }
function Load-State {
    $s = New-State
    if (Test-Path -LiteralPath $StatePath) {
        try {
            $j = [IO.File]::ReadAllText($StatePath, [Text.Encoding]::UTF8) | ConvertFrom-Json
            $s.dispatched_ids  = @($j.dispatched_ids | ForEach-Object { [int]$_ })
            $s.last_dispatch_ts = [double]$j.last_dispatch_ts
            $s.hops = @($j.hops | Where-Object { $_ } | ForEach-Object { @{ ch = [string]$_.ch; ts = [double]$_.ts } })
            $s.baseline_done = [bool]$j.baseline_done
            $s.baseline_max_id = [int]$j.baseline_max_id
        } catch { Write-Log "WARN: state load failed, starting fresh ($($_.Exception.Message))" }
    }
    return $s
}
function Save-State {
    if ($DryRun) { return }
    $State.dispatched_ids = @($State.dispatched_ids | Select-Object -Last 1000)
    $o = [ordered]@{ dispatched_ids = @($State.dispatched_ids); last_dispatch_ts = $State.last_dispatch_ts;
                     hops = @($State.hops | ForEach-Object { [ordered]@{ ch = $_.ch; ts = $_.ts } });
                     baseline_done = $State.baseline_done; baseline_max_id = $State.baseline_max_id }
    $tmp = "$StatePath.tmp"
    [IO.File]::WriteAllText($tmp, ($o | ConvertTo-Json -Depth 6), (New-Object Text.UTF8Encoding($false)))
    Move-Item -LiteralPath $tmp -Destination $StatePath -Force
}
function Now-Unix { [double][DateTimeOffset]::UtcNow.ToUnixTimeSeconds() }

# ---- signed webhook POST ----
function Get-Signature([int64]$T, [byte[]]$Body) {
    $hm = New-Object Security.Cryptography.HMACSHA256(, $Script:KeyBytes)
    $msg = [byte[]]([Text.Encoding]::UTF8.GetBytes("$T.") + $Body)
    $hash = $hm.ComputeHash($msg)
    return (($hash | ForEach-Object { $_.ToString('x2') }) -join '')
}
function Send-Webhook([string]$BodyJson) {
    $bytes = [Text.Encoding]::UTF8.GetBytes($BodyJson)
    $waits = @(2, 5, 10)
    $code = 0
    for ($a = 0; $a -le $waits.Count; $a++) {
        $t = [int64][DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
        $sig = Get-Signature $t $bytes
        try {
            $req = [Net.HttpWebRequest]::Create($WebhookUrl)
            $req.Method = 'POST'; $req.ContentType = 'application/json'; $req.UserAgent = 'grokbot-hub-relay/1.0'
            $req.Timeout = 20000; $req.ReadWriteTimeout = 20000; $req.ContentLength = $bytes.Length
            $req.Headers.Add('X-Relay-Signature', "t=$t,v1=$sig")
            $s = $req.GetRequestStream(); $s.Write($bytes, 0, $bytes.Length); $s.Close()
            $resp = $req.GetResponse(); $code = [int]$resp.StatusCode; $resp.Close()
            return @{ status = 'ok'; code = $code }
        } catch [Net.WebException] {
            $code = 0
            if ($_.Exception.Response) { $code = [int]$_.Exception.Response.StatusCode; $_.Exception.Response.Close() }
            if ($code -ge 400 -and $code -lt 500) { return @{ status = 'client_error'; code = $code } }
            Write-Log "webhook POST failed (attempt $($a+1), http=$code, $($_.Exception.Status))"
            if ($a -lt $waits.Count) { Start-Sleep -Seconds $waits[$a] }
        } catch {
            Write-Log "webhook POST error (attempt $($a+1)): $($_.Exception.GetType().Name)"
            if ($a -lt $waits.Count) { Start-Sleep -Seconds $waits[$a] }
        }
    }
    return @{ status = 'retry'; code = $code }
}
function Build-Payload($Items) {
    $m = @()
    foreach ($it in $Items) {
        $m += [ordered]@{ id = [int]$it.id; sender = [string]$it.sender; channel = [string]$it.channel;
                          ref_id = [string]$it.ref_id; kind = [string]$it.kind; created_at = [string]$it.created_at }
    }
    $o = [ordered]@{ source = 'grokbot-workspace-bridge'; agent = $Agent; mentions = @($m) }
    return ($o | ConvertTo-Json -Depth 5 -Compress)
}

# ---- inbox sync ----
function Sync-Inbox([string]$Reason) {
    $inbox = Invoke-Hub "/api/v1/inbox?unread_only=true&mark_read=false&limit=200"
    $items = @($inbox.items)

    if (-not $State.baseline_done) {
        $max = 0
        foreach ($it in $items) {
            $c = [DateTimeOffset]::Parse([string]$it.created_at, [Globalization.CultureInfo]::InvariantCulture)
            if ($c -le $StartTime -and [int]$it.id -gt $max) { $max = [int]$it.id }
        }
        $State.baseline_max_id = $max; $State.baseline_done = $true
        $cnt = @($items | Where-Object { [int]$_.id -le $max }).Count
        Write-Log "BASELINE: $cnt existing unread item(s) up to id=$max treated as already seen (not dispatched)$(if($DryRun){' [dry-run, not persisted]'})"
        Save-State
    }

    $actionable = @()
    foreach ($it in $items) {
        $iid = [int]$it.id
        if ($it.sender -eq $Agent) { continue }
        if ($iid -le $State.baseline_max_id) { continue }
        if ($State.dispatched_ids -contains $iid) { continue }
        $actionable += $it
    }

    if ($DryRun -and $actionable.Count -eq 0 -and $items.Count -gt 0) {
        $s = @($items | Where-Object { $_.sender -ne $Agent } | Select-Object -Last 1)
        if ($s.Count -gt 0) { Write-Log "DRYRUN sample payload (newest unread item, would NOT be sent): $(Build-Payload $s)" }
    }
    if ($actionable.Count -eq 0) { $Script:Pending = $false; return }

    $now = Now-Unix
    if (-not $Once -and (($now - $State.last_dispatch_ts) -lt $CooldownSec)) {
        Write-Log "cooldown active; deferring $($actionable.Count) item(s)"; $Script:Pending = $true; return
    }
    $State.hops = @($State.hops | Where-Object { ($now - $_.ts) -le $HopWindow })
    $allowed = @(); $blocked = @()
    foreach ($it in $actionable) {
        $ch = if ($it.channel) { [string]$it.channel } else { 'general' }
        $n = @($State.hops | Where-Object { $_.ch -eq $ch }).Count + @($allowed | Where-Object { $_.channel -eq $it.channel }).Count
        if ($n -lt $MaxHops) { $allowed += $it } else { $blocked += $ch }
    }
    if ($blocked.Count -gt 0) { Write-Log "LOOP GUARD: rate-limited channel(s) $((($blocked | Sort-Object -Unique) -join ',')) (>$MaxHops per ${HopWindow}s); deferred" ; $Script:Pending = $true } else { $Script:Pending = $false }
    if ($allowed.Count -eq 0) { return }

    $payload = Build-Payload $allowed
    if ($DryRun) { Write-Log "DRYRUN would POST ($($allowed.Count) mention(s)): $payload"; return }

    $res = Send-Webhook $payload
    if ($res.status -eq 'ok' -or $res.status -eq 'client_error') {
        if ($res.status -eq 'ok') { Write-Log "dispatched ids=$((@($allowed | ForEach-Object { $_.id }) -join ',')) http=$($res.code) reason=$Reason" }
        else { Write-Log "webhook rejected with http=$($res.code) (4xx) for ids=$((@($allowed | ForEach-Object { $_.id }) -join ',')); marking as handled, moving on" }
        foreach ($it in $allowed) {
            if ($State.dispatched_ids -notcontains [int]$it.id) { $State.dispatched_ids += [int]$it.id }
            $State.hops += @{ ch = $(if ($it.channel) { [string]$it.channel } else { 'general' }); ts = $now }
        }
        $State.last_dispatch_ts = $now
        Save-State
    } else {
        Write-Log "webhook delivery failed after retries (http=$($res.code)); will retry on next sync"
        $Script:Pending = $true
    }
}

# ---- main ----
if ($SendTest) {
    $body = "{`"source`":`"grokbot-workspace-bridge`",`"agent`":`"$Agent`",`"test`":true,`"mentions`":[]}"
    $res = Send-Webhook $body
    Write-Log "TEST POST result: status=$($res.status) http=$($res.code)"
    if ($res.status -eq 'ok') { exit 0 } else { exit 2 }
}

$mutex = $null
if (-not $DryRun -and -not $Once) {
    $mutex = New-Object Threading.Mutex($false, 'Global\GrokBot_HubRelay')
    if (-not $mutex.WaitOne(0)) { Write-Log "another relay instance is already running; exiting"; exit 0 }
}

$State = Load-State
$st = Invoke-Hub "/api/v1/status"
Write-Log "relay start: hub auth=@$($st.you.name) unread=$($st.you.unread_inbox_count) pid=$PID dryrun=$DryRun once=$Once baseline_done=$($State.baseline_done)"
try { Sync-Inbox 'startup' } catch { Write-Log "WARN: startup sync failed: $($_.Exception.Message)" }
if ($Once) { Write-Log "once: done"; exit 0 }

$lastSync = Get-Date
$backoff = 1
while ($true) {
    $h = $Hosts[$Script:ActiveIdx % $Hosts.Count]
    $sseUrl = "http://${h}:$Port/api/v1/events/stream?agent_filter=$([uri]::EscapeDataString($Agent))"
    $resp = $null; $reader = $null
    try {
        $req = [Net.HttpWebRequest]::Create($sseUrl)
        $req.Method = 'GET'; $req.Accept = 'text/event-stream'
        $req.Headers.Add('Authorization', "Bearer $Script:Token")
        $req.Timeout = 15000; $req.ReadWriteTimeout = 50000
        $resp = $req.GetResponse()
        $reader = New-Object IO.StreamReader($resp.GetResponseStream(), [Text.Encoding]::UTF8)
        $backoff = 1; $evName = 'message'; $hasData = $false
        while ($true) {
            $line = $reader.ReadLine()
            if ($null -eq $line) { Write-Log "SSE stream closed by server"; break }
            if ($line -eq '') {
                if ($hasData) {
                    if ($evName -eq 'connected') { Write-Log "SSE connected (host $h)" }
                    if ($evName -ne 'heartbeat' -and $evName -ne 'ping') {
                        if ($evName -ne 'connected') { Write-Log "SSE event: $evName" }
                        Start-Sleep -Milliseconds $DebounceMs
                        try { Sync-Inbox "sse-$evName" } catch { Write-Log "WARN: sync failed: $($_.Exception.Message)" }
                        $lastSync = Get-Date
                    }
                    $hasData = $false
                }
                $evName = 'message'
            } elseif ($line.StartsWith('event:')) { $evName = $line.Substring(6).Trim() }
            elseif ($line.StartsWith('data:')) { $hasData = $true }

            $due = (((Get-Date) - $lastSync).TotalSeconds -ge $CatchupSec)
            $pendDue = ($Script:Pending -and (((Now-Unix) - $State.last_dispatch_ts) -ge $CooldownSec) -and (((Get-Date) - $lastSync).TotalSeconds -ge 20))
            if ($due -or $pendDue) {
                try { Sync-Inbox 'poll' } catch { Write-Log "WARN: poll sync failed: $($_.Exception.Message)" }
                $lastSync = Get-Date
            }
        }
    } catch {
        Write-Log "SSE disconnect on $h ($($_.Exception.Message)); fallback poll, retry in ${backoff}s"
    } finally {
        if ($reader) { try { $reader.Close() } catch {} }
        if ($resp) { try { $resp.Close() } catch {} }
    }
    try { Sync-Inbox 'fallback-poll' } catch { Write-Log "WARN: fallback poll failed: $($_.Exception.Message)" }
    $lastSync = Get-Date
    $Script:ActiveIdx = ($Script:ActiveIdx + 1) % $Hosts.Count
    Start-Sleep -Seconds $backoff
    $backoff = [Math]::Min($backoff * 2, 30)
}
