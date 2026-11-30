param([string]$Container='spark', [string]$Destination='')
$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
$containerUid=(docker exec $Container id -u).Trim()
if ($LASTEXITCODE -ne 0) {throw 'Container must be running.'}
$containerGid=(docker exec $Container id -g).Trim()
$containerHome=(docker exec $Container python -c 'from pathlib import Path; print(Path.home())').Trim()
$version=(docker exec $Container python -c 'import pyspark; print(pyspark.__version__)').Trim()
if ($LASTEXITCODE -ne 0 -or $version -ne '3.5.0') {throw "Expected existing Spark 3.5.0, found $version. No changes made."}
if (-not $Destination) { $Destination="$containerHome/work/Course_2_Agentic_Data_Engineering" }
docker exec $Container test -e $destination
if ($LASTEXITCODE -eq 0) {throw "Destination already exists: $destination. Preserve it; choose a separate manual destination."}
docker exec -u root $Container mkdir -p $destination
if ($LASTEXITCODE -ne 0) {throw 'Could not create course folder.'}
docker cp "$PSScriptRoot/." "${Container}:$destination"
if ($LASTEXITCODE -ne 0) {throw 'Copy failed.'}
docker exec -u root $Container chown -R "${containerUid}:${containerGid}" $destination
if ($LASTEXITCODE -ne 0) {throw 'Ownership update failed.'}
Write-Host "Added course at $destination. Open existing Jupyter http://localhost:8888."
Write-Host 'Restart kernel and open 00_Environment_Check.ipynb.'
