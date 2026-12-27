# 一键门禁（Windows / PowerShell 版）：与 eval/ci/run_ci.sh 等价，跑同一套 pytest + eval_gate.py
# 用法：
#   powershell -ExecutionPolicy Bypass -File eval\ci\run_ci.ps1
#   powershell -ExecutionPolicy Bypass -File eval\ci\run_ci.ps1 -Real -Set minimal -Base http://192.168.164.128:8123
param(
    [switch]$Real,
    [ValidateSet("minimal", "full")][string]$Set = "minimal",
    [string]$Base = $(if ($env:EVAL_BASE) { $env:EVAL_BASE } else { "http://127.0.0.1:8123" }),
    [string]$Python = ""
)

$ErrorActionPreference = "Continue"
$Here = Split-Path -Parent $MyInvocation.MyCommand.Path
$Root = Split-Path -Parent $Here          # eval/

if (-not $Python) {
    $Candidates = @(
        (Join-Path $Root ".venv\Scripts\python.exe"),
        "python"
    )
    foreach ($c in $Candidates) {
        if ((Test-Path $c) -or (Get-Command $c -ErrorAction SilentlyContinue)) { $Python = $c; break }
    }
}
if (-not $Python) { Write-Host "[run_ci] 找不到 Python 解释器" -ForegroundColor Red; exit 2 }

$Mode = if ($Real) { "real" } else { "dry-run" }
Write-Host "[run_ci] 解释器：$Python"
Write-Host "[run_ci] 门禁目录：$Root  模式：$Mode  评测集：$Set"

Write-Host "─────────────────────────────────────────────────────────────────────────"
Write-Host "[run_ci] 第 1 层：pytest 单测（零 Token）"
& $Python -m pytest --version *> $null
if ($LASTEXITCODE -eq 0) {
    Push-Location $Root
    & $Python -m pytest tests -q
    $rc = $LASTEXITCODE
    Pop-Location
} else {
    Write-Host "[run_ci] 当前解释器没有 pytest，跳过第 1 层（请用带 pytest 的虚拟环境）"
    $rc = 0
}
if ($rc -ne 0) { Write-Host "[run_ci] 第 1 层失败（exit $rc）→ 阻断" -ForegroundColor Red; exit $rc }

Write-Host "─────────────────────────────────────────────────────────────────────────"
if ($Real) {
    Write-Host "[run_ci] 第 2 层：eval_gate --real（真跑，产生 Token 费用）→ $Base"
    & $Python (Join-Path $Root "eval_gate.py") --set $Set --real --base $Base
} else {
    Write-Host "[run_ci] 第 2 层：eval_gate --dry-run（不联网不花钱）"
    & $Python (Join-Path $Root "eval_gate.py") --set $Set --dry-run
}
$rc = $LASTEXITCODE
Write-Host "─────────────────────────────────────────────────────────────────────────"
if ($rc -eq 0) { Write-Host "[run_ci] 门禁通过（exit 0）" -ForegroundColor Green }
elseif ($rc -eq 1) { Write-Host "[run_ci] 门禁拦住（exit 1）" -ForegroundColor Yellow }
else { Write-Host "[run_ci] 脚本 / 环境异常（exit $rc）" -ForegroundColor Red }
exit $rc
