param([switch]$Demo,[switch]$SecondWorker)
$ErrorActionPreference="Stop"
Set-Location "$PSScriptRoot/.."
$java=if(Test-Path ".tools/jdk21.0.13_1/bin/java.exe"){".tools/jdk21.0.13_1/bin/java.exe"}else{"java"}
New-Item -Force -ItemType Directory .tools | Out-Null
function Start-QueueService($name,$port) {
 $options="-jar $name-service/target/$name-service-1.0.jar --server.port=$port"
 if($Demo){$options+=" --spring.profiles.active=demo"}
 $process=Start-Process $java -ArgumentList $options -WindowStyle Hidden -PassThru -RedirectStandardOutput ".tools/$port.log" -RedirectStandardError ".tools/$port.err.log"
 Write-Output "$name PID $($process.Id) on $port"
}
if($SecondWorker){Start-QueueService worker 18082}
else{
 Start-QueueService producer 18080
 Start-QueueService worker 18081
}
