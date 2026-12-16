param(
    [string]$Python = 'python',
    [string]$Log = (Join-Path $PSScriptRoot 'graph_api.log')
)

$ErrorActionPreference = 'Stop'
if (-not $env:NEO4J_PASSWORD) {
    $secret = Read-Host 'Neo4j password' -AsSecureString
    $env:NEO4J_PASSWORD = [System.Net.NetworkCredential]::new('', $secret).Password
}
$api = Join-Path $PSScriptRoot 'api.py'
$process = Start-Process -FilePath $Python -ArgumentList @('-B', '-u', ('"' + $api + '"')) `
    -WorkingDirectory $PSScriptRoot -WindowStyle Hidden -PassThru `
    -RedirectStandardOutput $Log -RedirectStandardError "$Log.err"
for ($i = 0; $i -lt 20; $i++) {
    $process.Refresh()
    if ($process.HasExited) { throw "API exited. See $Log.err" }
    try {
        $health = Invoke-RestMethod 'http://127.0.0.1:8003/health' -TimeoutSec 2
        if ($health.status -eq 'ok' -and $health.pid -eq $process.Id) {
            Write-Output "Neo4j API PID $($process.Id). Log: $Log"
            return
        }
    } catch {
        Write-Verbose $_.Exception.Message
    }
    Start-Sleep -Milliseconds 500
}
throw "API health check timed out. PID $($process.Id). See $Log.err"
