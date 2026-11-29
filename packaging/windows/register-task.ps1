# Start the shared-compute daemon at logon, as a scheduled task of this user.
# Run in PowerShell:  powershell -ExecutionPolicy Bypass -File register-task.ps1 [-Exe PATH]
# Remove:             Unregister-ScheduledTask -TaskName shared-compute -Confirm:$false
# `daemon --detach` starts the daemon without a window and returns once it answers; its own console shows for
# those few seconds.
param([string]$Exe = (Get-Command shared-compute -ErrorAction Stop).Source)

$action = New-ScheduledTaskAction -Execute $Exe -Argument 'daemon --detach'
$trigger = New-ScheduledTaskTrigger -AtLogOn -User "$env:USERDOMAIN\$env:USERNAME"
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries `
	-ExecutionTimeLimit (New-TimeSpan -Minutes 5)
Register-ScheduledTask -TaskName shared-compute -Action $action -Trigger $trigger -Settings $settings -Force |
	Out-Null
Start-ScheduledTask -TaskName shared-compute
