# 仓库根目录运行。用 Go overlay 构建固定并发对照，不向 SDK 暴露压测开关。
param(
    [Parameter(Mandatory)][string]$OutputDir,
    [ValidateSet('build','A','B')][string]$Group = 'build',
    [string]$Plan,
    [switch]$WithBaseline,
    [switch]$Recovery
)
$ErrorActionPreference = 'Stop'
$null = New-Item -ItemType Directory -Force -Path "$OutputDir/bin"
$dir = (Resolve-Path -LiteralPath $OutputDir).Path
if ($Group -eq 'build') {
    $file = (Resolve-Path 'postgres/pgqueue/internal/txqueue/lanes.go').Path
    $source = [IO.File]::ReadAllText($file)
    $signature = 'func (g *laneGate) canStart(key laneKey, ticket *laneTicket) bool {'
    if (!$source.Contains($signature)) { throw "missing canStart in $file" }
    $env:GOOS='linux'
    $env:GOARCH='amd64'
    $env:CGO_ENABLED='0'
    $sources=@{}
    if($WithBaseline){
        # 先恢复当时的两路默认版，避免后续的重启修复混入历史分档对照。
        $sources=& "$PSScriptRoot/recovery-sweep.ps1" -OutputDir $dir -Group overlay
        $source=[IO.File]::ReadAllText($sources[$file])
    }
    [IO.File]::WriteAllText("$dir/after.json",(@{Replace=$sources} | ConvertTo-Json -Compress))
    go test "-overlay=$dir/after.json" -c -o "$dir/bin/after" ./postgres/integration
    if ($LASTEXITCODE) { throw 'compile after' }
    if ($WithBaseline) {
        # 只在临时副本恢复上一版准入规则。核对 Git blob，避免源码变化后静默比较错版本。
        $tmp = Join-Path ([IO.Path]::GetTempPath()) ([guid]::NewGuid().ToString('N'))
        $null = New-Item -ItemType Directory -Path $tmp
        [IO.File]::WriteAllText("$tmp/lanes.go",$source.Replace("`r`n","`n"))
        Push-Location -LiteralPath $tmp
        try {
            $patch=[IO.File]::ReadAllText("$PSScriptRoot/admission-before.diff.txt")
            [IO.File]::WriteAllText("$tmp/before.diff",$patch.Replace("`r`n","`n"))
            git -c core.autocrlf=false apply --unidiff-zero before.diff
            if ($LASTEXITCODE -or (git hash-object --no-filters lanes.go) -ne 'd8a570f3fa46ca51e4bd2eea758e08bdb7eb8c36') { throw 'baseline mismatch' }
            $source=[IO.File]::ReadAllText("$tmp/lanes.go")
        } finally {
            Pop-Location
            Remove-Item -LiteralPath "$tmp/lanes.go","$tmp/before.diff"
            Remove-Item -LiteralPath $tmp
        }
        [IO.File]::WriteAllText("$dir/before.go",$source)
        $sources[$file]="$dir/before.go"
        [IO.File]::WriteAllText("$dir/before.json",(@{Replace=$sources} | ConvertTo-Json -Compress))
        go test "-overlay=$dir/before.json" -c -o "$dir/bin/before" ./postgres/integration
        if ($LASTEXITCODE) { throw 'compile before' }
    }
    foreach ($n in 1..4) {
        $body = @"
$signature
    if !key.lookup {
        if key.source == protocol.Resident { return g.running < 1 }
        return g.running < $n
    }
"@
        $overlay = "$dir/spot$n.go"
        [IO.File]::WriteAllText($overlay,$source.Replace($signature,$body))
        $sources[$file]=$overlay
        [IO.File]::WriteAllText("$dir/spot$n.json",(@{Replace=$sources} | ConvertTo-Json -Compress))
        go test "-overlay=$dir/spot$n.json" -c -o "$dir/bin/spot$n" ./postgres/integration
        if ($LASTEXITCODE) { throw "compile spot$n" }
        Write-Output "spot$n $((Get-FileHash "$dir/bin/spot$n").Hash)"
    }
    return
}
if (!$Plan) { throw 'Specify grid, compare, repeat or label,binary,profile,seconds,restart entries separated by |.' }
if ($Group -eq 'A') { $dbCPU='0-4';$appCPU='5-7' }
else { $dbCPU='8-12';$appCPU='13-15' }
if ($Plan -eq 'grid') {
    $entries = foreach ($entry in 'short1','short2','second3','second4','long2','long1','long4','long3','second1','second2','short3','short4') {
        $profile=$entry.Substring(0,$entry.Length-1)
        $n=[int]$entry.Substring($entry.Length-1)
        if ($Group -eq 'B') { $n=5-$n }
        $seconds=if ($profile -eq 'long') {65} else {45}
        "band_${Group}_${profile}_$n,spot$n,$profile,$seconds,0"
    }
    $Plan=$entries -join '|'
} elseif ($Plan -eq 'repeat') {
    $order=if ($Group -eq 'A') {'after','before'} else {'before','after'}
    $Plan=($order | ForEach-Object { "repeat_${Group}_short_$_,$_,short,90,1" }) -join '|'
} elseif ($Plan -eq 'compare') {
    $old=$Group -eq 'A'
    $entries = foreach ($profile in 'short','second','long','long','second','short') {
        $version=if ($old) {'before'} else {'after'}
        "check_${Group}_${profile}_$version,$version,$profile,90,1"
        $old=!$old
    }
    $Plan=$entries -join '|'
}
$rows=if($Recovery){180000}else{100000}
$failed=@()
foreach ($run in $Plan.Split('|')) {
    $label,$bin,$profile,$seconds,$restart = $run.Split(',')
    if ($label -notmatch '^[a-zA-Z0-9_-]+$' -or $bin -notmatch '^[a-zA-Z0-9_-]+$' -or $profile -notin 'short','second','long' -or $seconds -notmatch '^\d+$' -or $restart -notin '0','1') {throw "bad run $run"}
    if (!(Test-Path -LiteralPath "$dir/bin/$bin")) {throw "missing $bin"}
    $name="spot-sweep-$([Guid]::NewGuid().ToString('N').Substring(0,12))"
    $log="$dir/$label.log"
    if (Test-Path -LiteralPath $log) {throw "existing run $log"}
    $db = docker run -d --rm --name $name --network none --cpuset-cpus $dbCPU --memory 3g --memory-swap 3g --shm-size 256m -e POSTGRES_HOST_AUTH_METHOD=trust postgres:16.15-alpine -c shared_preload_libraries=pg_stat_statements -c track_io_timing=on -c shared_buffers=128MB -c synchronous_commit=on -c fsync=on -c max_connections=100
    if ($LASTEXITCODE) {throw 'postgres startup'}
    try {
        for ($i=0; $i -lt 40; $i++) {
            Start-Sleep -Seconds 1
            docker exec $db pg_isready -U postgres -h 127.0.0.1 2>$null | Out-Null
            if (!$LASTEXITCODE) {break}
        }
        docker exec $db psql -U postgres -X -q -v ON_ERROR_STOP=1 -c 'CREATE EXTENSION pg_stat_statements'
        if ($LASTEXITCODE) {throw 'create pg_stat_statements'}
        Write-Output "Starting $Group $label $bin $profile $seconds restart=$restart $(Get-Date -Format o)"
        $startCPU=(docker exec $db cat /sys/fs/cgroup/cpu.stat | Select-String '^usage_usec ').Line.Split(' ')[1]
        docker run --rm --network "container:$db" --cpuset-cpus $appCPU --memory 2g --memory-swap 2g --mount "type=bind,source=$dir\bin,target=/bench,readonly" -e GOMAXPROCS=3 -e YOMI_SPOT_TEST_DSN='postgres://postgres@127.0.0.1:5432/postgres?sslmode=disable' -e "YOMI_SPOT_PROCESS_LOAD=$rows/5/100/100/$($seconds)s" -e "YOMI_SPOT_LOAD_PROFILE=$profile" -e YOMI_SPOT_LOAD_DB_STATS=1 -e "YOMI_SPOT_LOAD_RECOVERY=$([int]$Recovery.IsPresent)" -e YOMI_SPOT_DYNAMIC_RESIDENTS=10 -e "YOMI_SPOT_RESTART=$restart" postgres:16.15-alpine "/bench/$bin" '-test.run=^TestWorkerProcessLoad$' '-test.timeout=10m' '-test.v' 2>&1 | Tee-Object -FilePath $log
        $status=$LASTEXITCODE
        if ($status) { $failed+=$label }
        $endCPU=(docker exec $db cat /sys/fs/cgroup/cpu.stat | Select-String '^usage_usec ').Line.Split(' ')[1]
        $info="group=$Group bin=$bin seconds=$seconds restart=$restart db_cpu_usec=$([long]$endCPU-[long]$startCPU) status=$status"
        $info | Set-Content -Encoding utf8 "$dir/$label.meta"
        Write-Output "Finished $label $info $(Get-Date -Format o)"
    } finally {
        docker stop --timeout 5 $db | Out-Null
    }
}
if ($failed.Count) { throw "failed runs $failed" }
