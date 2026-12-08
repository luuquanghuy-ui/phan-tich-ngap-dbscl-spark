param(
    [ValidateSet('setup','download','covariates','comparison','analyze','benchmark','report','verify','full','all')]
    [string]$Stage='all'
)
$ErrorActionPreference='Stop'
Set-Location -LiteralPath $PSScriptRoot
$pythonExe=Join-Path $PSScriptRoot '.venv\Scripts\python.exe'
function Invoke-PythonStep {
    param([string[]]$Arguments)
    & $pythonExe @Arguments
    if($LASTEXITCODE -ne 0){throw "Python step failed: $Arguments"}
}
if($Stage -eq 'setup'){
    if(-not (Test-Path -LiteralPath $pythonExe)){python -m venv .venv}
    Invoke-PythonStep -Arguments @('-m','pip','install','-r','requirements-lock.txt')
    Invoke-PythonStep -Arguments @('scripts/bootstrap_jars.py')
    exit
}
if(-not (Test-Path -LiteralPath $pythonExe)){throw 'Run .\run.ps1 setup first'}
if($Stage -eq 'full'){
    Invoke-PythonStep -Arguments @('-u','-m','mekong.workflow')
    exit
}
if($Stage -in @('download','all')){
    Invoke-PythonStep -Arguments @('scripts/probe_sources.py')
    Invoke-PythonStep -Arguments @('-u','-m','mekong.acquire','catalog')
    Invoke-PythonStep -Arguments @('-u','-m','mekong.acquire','sample')
    Invoke-PythonStep -Arguments @('-u','-m','mekong.acquire','download','--workers','8','--max-gb','25')
}
if($Stage -in @('covariates','all')){Invoke-PythonStep -Arguments @('-u','-m','mekong.download_covariates')}
if($Stage -in @('comparison','all')){Invoke-PythonStep -Arguments @('-u','-m','mekong.download_comparison')}
if($Stage -in @('analyze','all')){
    Invoke-PythonStep -Arguments @('-m','pytest','-q','--disable-warnings')
    Invoke-PythonStep -Arguments @('-u','-m','mekong.audit','--validate')
    Invoke-PythonStep -Arguments @('-u','-m','mekong.audit')
    Invoke-PythonStep -Arguments @('-u','-m','mekong.pipeline','--master','local[4]','--partitions','16')
    Invoke-PythonStep -Arguments @('-u','-m','mekong.scope')
}
if($Stage -in @('benchmark','all')){Invoke-PythonStep -Arguments @('-u','-m','mekong.benchmark')}
if($Stage -in @('report','all')){Invoke-PythonStep -Arguments @('-u','-m','mekong.report')}
if($Stage -in @('verify','full','all')){Invoke-PythonStep -Arguments @('-u','-m','mekong.verify')}
