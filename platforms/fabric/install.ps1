# Run from the repository root. Keeps the Fabric Livy SDK and connector pins together in .venv-fabric.
$ErrorActionPreference = "Stop"
$commit = "bc3b29f844935a58972e3e4abb6c0e0744308298"
$base = "https://raw.githubusercontent.com/arshadali-dev/fabric-spark-livy-connect/$commit/dist"
$wheels = [ordered]@{
    "microsoft_fabric_livy-0.1.0.dev2-py3-none-any.whl" = "dc5cafd1b12a0f83832e2bdd17754ad7eeabd4f4e059c2e3e2960b9114a5529d"
    "fabric_spark_livy_connect-1.0.1.dev1-py3-none-any.whl" = "7ac795228b0db6c1b44588be41e304d58249a13b38c3ee6e6908bd392f63bcaa"
}
New-Item -Type Directory -Force .pkg | Out-Null
foreach ($wheel in $wheels.Keys) {
    Invoke-WebRequest -UseBasicParsing "$base/$wheel" -OutFile ".pkg\$wheel"
    if ((Get-FileHash ".pkg\$wheel" -Algorithm SHA256).Hash -ne $wheels[$wheel]) {
        throw "SHA256 mismatch: $wheel"
    }
}

$venv = ".venv-fabric"
$python = "$venv\Scripts\python.exe"
$basePython = uv python find --system 3.13
if ($LASTEXITCODE) { throw "Python 3.13 is required" }
if (Test-Path $venv) {
    $backup = "$venv-backup-$(Get-Date -Format yyyyMMddHHmmss)"
    Rename-Item $venv $backup
    Write-Host "Previous environment saved in $backup"
}
& $basePython -m venv $venv
if ($LASTEXITCODE) { throw "Cannot create Python 3.13 environment" }
foreach ($wheel in $wheels.Keys) {
    & $python -m pip install ".pkg\$wheel"
    if ($LASTEXITCODE) { throw "Cannot install $wheel" }
}
& $python -m pip install pysail tpchgen-cli pandas pyarrow requests azure-identity nbclient nbformat ipykernel
if ($LASTEXITCODE) { throw "Cannot install runner dependencies" }
& $python -m pip check
if ($LASTEXITCODE) { throw "Dependency check failed" }
& $python -c "from fabric.spark.livy.connect import FabricSparkSession; from pysail.spark import SparkConnectServer; from importlib.metadata import version; print('pysail', version('pysail'), '| fabric-spark-livy-connect', version('fabric-spark-livy-connect'), '| microsoft-fabric-livy', version('microsoft-fabric-livy'), '| pyspark-client', version('pyspark-client'))"
if ($LASTEXITCODE) { throw "Connector import failed" }
