Write-Host "===================================================" -ForegroundColor Cyan
Write-Host "    MANATUABON STARTUP" -ForegroundColor Cyan
Write-Host "===================================================" -ForegroundColor Cyan
Write-Host ""

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location -Path $ScriptDir

$PythonExe = Join-Path $ScriptDir ".venv\Scripts\python.exe"
if (-not (Test-Path $PythonExe)) {
	$PythonExe = "python"
}

Write-Host "[1/14] Migrating database schema..." -ForegroundColor Yellow
& $PythonExe -m manatuabon.db.db_init

Write-Host "[2/14] Starting UI Server (Port 8765)..." -ForegroundColor Green
Start-Process -FilePath $PythonExe -ArgumentList "-m http.server 8765 --bind 127.0.0.1" -Wait:$false

Write-Host "[3/14] Starting Agent Brain (Port 7777)..." -ForegroundColor Green
Start-Process -FilePath $PythonExe -ArgumentList "-m manatuabon --watch `"$ScriptDir\renders`" --inbox `"$ScriptDir\inbox`" --port 7777" -Wait:$false
Write-Host "        Ingest stores importer bundles as-is (no LLM rewriting)" -ForegroundColor DarkCyan

Write-Host "[4/14] Starting MAST Worker (JWST archive)..." -ForegroundColor Green
Start-Process -FilePath $PythonExe -ArgumentList "-m manatuabon.workers.mast_worker" -Wait:$false

Write-Host "[5/14] Starting ALMA/SETI Radio Worker..." -ForegroundColor Green
Start-Process -FilePath $PythonExe -ArgumentList "-m manatuabon.workers.radio_worker" -Wait:$false

Write-Host "[6/14] Launching Observatory Dashboard (Port 8766)..." -ForegroundColor Magenta
Start-Process -FilePath $PythonExe -ArgumentList "-m http.server 8766 --bind 127.0.0.1" -Wait:$false

Write-Host "[7/14] Starting High-Energy Transient Worker (Swift/MAXI)..." -ForegroundColor Green
Start-Process -FilePath $PythonExe -ArgumentList "-m manatuabon.workers.transient_worker" -Wait:$false

Write-Host "[8/14] Starting MCP Server (stdio + SSE port 8808)..." -ForegroundColor Yellow
Start-Process -FilePath $PythonExe -ArgumentList "-m manatuabon.mcp.mcp_server --sse 8808" -Wait:$false

Write-Host "[9/14] Starting Simulation Worker (orbital, accretion, pulsar)..." -ForegroundColor Cyan
Start-Process -FilePath $PythonExe -ArgumentList "-m manatuabon.workers.simulation_worker --interval 60" -Wait:$false

Write-Host "[10/14] Starting Galactic Center Monitor + EHT Ingest..." -ForegroundColor Cyan
Start-Process -FilePath $PythonExe -ArgumentList "-m manatuabon.monitors.galactic_center_monitor --interval 3600" -Wait:$false

Write-Host "[11/14] Starting Vela Pulsar Glitch Watch..." -ForegroundColor Cyan
Start-Process -FilePath $PythonExe -ArgumentList "-m manatuabon.monitors.vela_glitch_watch --interval 3600" -Wait:$false

Write-Host "[12/14] Starting Wiki Edit Applier (polls proposals/approved/ every 60s)..." -ForegroundColor Cyan
Start-Process -FilePath $PythonExe -ArgumentList "scripts\run_wiki_worker.py --worker applier --interval 60" -Wait:$false

Write-Host "[13/14] Starting Wiki Synthesis Worker (hourly LLM-drafted proposals, human-approved)..." -ForegroundColor Cyan
Start-Process -FilePath $PythonExe -ArgumentList "scripts\run_wiki_worker.py --worker synthesis --interval 3600" -Wait:$false

Write-Host "[14/14] Starting Wiki Lint Worker (every 30 min, read-only)..." -ForegroundColor Cyan
Start-Process -FilePath $PythonExe -ArgumentList "scripts\run_wiki_worker.py --worker lint --interval 1800" -Wait:$false

Write-Host ""
Write-Host "  Main UI:      http://localhost:8765/manatuabon_v5.html" -ForegroundColor White
Write-Host "  Observatory:  http://localhost:8766/manatuabon_observatory.html" -ForegroundColor Magenta
Write-Host "  Agent Bridge: http://localhost:7777/status" -ForegroundColor Green
Write-Host "  MCP Server:   http://localhost:8808/sse  (Claude Desktop: stdio)" -ForegroundColor Yellow
Write-Host ""
Write-Host "Close the new windows to stop the servers." -ForegroundColor Gray
Write-Host ""
