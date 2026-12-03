# Runs the full rerunnable verification: vet + tests + task replay + 100k evidence.
# Usage:  powershell -ExecutionPolicy Bypass -File scripts\run-all.ps1
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)

Write-Host '== go version =='
go version

Write-Host '== go vet ./... =='
go vet ./...
if ($LASTEXITCODE -ne 0) { throw 'go vet failed' }

Write-Host '== go test -count=1 ./... =='
go test -count=1 ./... 2>&1 | Tee-Object -FilePath observations\test-output.txt
if ($LASTEXITCODE -ne 0) { throw 'go test failed' }

Write-Host '== task replay (task/sample.json + task/replay-cases.json) =='
go run ./cmd/replay -task-dir task -data local-state/replay -out observations/replay-transcript.json
if ($LASTEXITCODE -ne 0) { throw 'replay failed' }

Write-Host '== 100k scan evidence =='
go run ./cmd/observe -n 100000 -page-size 20 -rare 3 -out observations
if ($LASTEXITCODE -ne 0) { throw 'observe failed' }

Write-Host 'ALL CHECKS PASSED'
