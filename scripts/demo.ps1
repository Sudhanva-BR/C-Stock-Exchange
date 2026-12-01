# Starts the exchange, three liquidity bots and a trader terminal (Windows).
#
#   powershell -ExecutionPolicy Bypass -File scripts\demo.ps1
#
# Each process opens in its own window; close them (or type quit) to stop.
param(
    [string]$BuildDir = "build"
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent (Split-Path -Parent $MyInvocation.MyCommand.Path)
Set-Location $root

if (-not (Test-Path "$BuildDir\src\exchange.exe")) {
    cmake -S . -B $BuildDir -G "MinGW Makefiles" -DCMAKE_BUILD_TYPE=Release
    cmake --build $BuildDir -j
}

New-Item -ItemType Directory -Force -Path data | Out-Null

Start-Process -FilePath "$BuildDir\src\exchange.exe" -ArgumentList "--no-spin"
Start-Sleep -Seconds 1

foreach ($index in 1..3) {
    Start-Process -FilePath "$BuildDir\tools\liquidity_bot.exe" `
        -ArgumentList "--user bot$index --seed $index --quiet"
}
Start-Sleep -Seconds 1

Start-Process -FilePath "$BuildDir\tools\web_dashboard.exe" -WorkingDirectory $root
Start-Sleep -Seconds 1
Start-Process "http://127.0.0.1:8080"

Write-Host "exchange, bots and dashboard (http://127.0.0.1:8080) running."
Write-Host "Opening the trader terminal (trader1/pass)."
Write-Host "Try: top | book AAPL | buy AAPL 100 189.40 | pos | fills | quit"
& "$BuildDir\tools\trader_terminal.exe" --user trader1 --pass pass
