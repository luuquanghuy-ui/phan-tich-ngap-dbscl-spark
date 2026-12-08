$ErrorActionPreference = 'Stop'
Set-Location -LiteralPath $PSScriptRoot
if (-not $env:JAVA_HOME) {
    $jdkEntry = Get-ChildItem 'HKLM:\SOFTWARE\JavaSoft\JDK' | Select-Object -Last 1
    $env:JAVA_HOME = $jdkEntry.GetValue('JavaHome')
}
& .\.venv\Scripts\python.exe -u -m mekong.standalone --inspect
if ($LASTEXITCODE -ne 0) { throw 'Spark startup failed. Read the error above.' }
