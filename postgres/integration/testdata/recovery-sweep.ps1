# 复用分档实验的资源与隔离策略。所有变体均由同一套测试驱动构建。
param(
    [Parameter(Mandatory)][string]$OutputDir,
    [ValidateSet('build','overlay','A','B')][string]$Group='build',
    [ValidateSet('diagnose','soak','verify')][string]$Plan='verify'
)
$ErrorActionPreference='Stop'
$null=New-Item -ItemType Directory -Force -Path "$OutputDir/bin"
$dir=(Resolve-Path -LiteralPath $OutputDir).Path
if ($Group -in 'A','B') {
    $other=$Group -eq 'B'
    if ($Plan -eq 'diagnose') {
        $test=if ($other) {'spread'} else {'quota'}
        $entries=@(
            "diag_${Group}_long_before,before,long,90,$([int](!$other))"
            "diag2_${Group}_long_before,before,long,90,$([int]$other)"
            "probe_${Group}_long_$test,$test,long,90,1"
            "probe_${Group}_long_after,after,long,90,1"
        )
    } else {
        $entries=foreach($p in 'long','short','second','second','short','long'){
            $changed=if($Plan -eq 'verify'){'final'}else{'after'}
            $label=if($other){$changed}else{'before'}
            $duration=if($p -eq 'second'){180}else{300}
            "${Plan}_${Group}_${p}_$label,$label,$p,$duration,1"
            $other=!$other
        }
    }
    & "$PSScriptRoot/admission-sweep.ps1" -OutputDir $dir -Group $Group -Plan ($entries -join '|') -Recovery
    return
}

# 只修改独立临时目录下的源码副本，核对还原结果后才创建 Go overlay。
$hashes=@{
    'postgres/pgqueue/internal/txqueue/db.go'='3f0eaf092b65edb7de6ce7cc6e40feeb29f6fe0b'
    'engine/internal/planner/sample.go'='7b9058dfe69baeeb3756043e1d7a656300b2fa38'
    'engine/internal/planner/capacity.go'='0448a524899cfd6b02f4befe5d0edfe068cbc7d9'
    'engine/internal/planner/fit.go'='ce37202736683880665b1c24c2f21f8538e37fe6'
    'engine/schedule.go'='c8d49f4043a1c54bec9f397fc751a2e731f97bad'
    'postgres/pgqueue/internal/txqueue/lanes.go'='f9bd1d39ffe19ecf436a66ac5ee62e50111a72de'
    'worker/internal/execution/executor.go'='aa2c970d5d2f55d6ab12084168ed383d012bf472'
    'worker/runtime.go'='874d1f1cfe3b45689d8fb31e473ae9bbe3dd4b1e'
}
$tmp=Join-Path ([IO.Path]::GetTempPath()) ([guid]::NewGuid().ToString('N'))
$null=New-Item -ItemType Directory -Path $tmp
$all=@{}
$worker=@{}
$quota=@{}
try {
    foreach($path in $hashes.Keys){
        $file=(Resolve-Path $path).Path
        $name=Split-Path $path -Leaf
        [IO.File]::WriteAllText("$tmp/$name",[IO.File]::ReadAllText($file).Replace("`r`n","`n"))
        $all[$file]="$dir/old-$name"
        if($path.StartsWith('worker/')){$worker[$file]=$all[$file]}else{$quota[$file]=$all[$file]}
    }
    $patch=[IO.File]::ReadAllText("$PSScriptRoot/recovery-before.diff.txt")
    [IO.File]::WriteAllText("$tmp/before.diff",$patch.Replace("`r`n","`n"))
    Push-Location -LiteralPath $tmp
    try {
        git -c core.autocrlf=false apply --unidiff-zero before.diff
        if ($LASTEXITCODE){throw 'cannot reconstruct recovery baseline'}
        foreach($path in $hashes.Keys){
            $name=Split-Path $path -Leaf
            if((git hash-object --no-filters $name) -ne $hashes[$path]){throw "baseline mismatch for $path"}
            Copy-Item -LiteralPath "$tmp/$name" -Destination "$dir/old-$name" -Force
        }
    } finally { Pop-Location }
} finally {
    foreach($path in $hashes.Keys){
        $name=Split-Path $path -Leaf
        Remove-Item -LiteralPath "$tmp/$name" -ErrorAction SilentlyContinue
    }
    Remove-Item -LiteralPath "$tmp/before.diff" -ErrorAction SilentlyContinue
    Remove-Item -LiteralPath $tmp
}
# 保护连接余量的改动在第一轮长测后加入。保留中间版用于复查失租场次。
$slots=(Resolve-Path 'postgres/pgqueue/internal/txqueue/control_slots.go').Path
$db=(Resolve-Path 'postgres/pgqueue/internal/txqueue/db.go').Path
$all[$slots]=''
$quota[$slots]=''
$worker[$db]=$all[$db]
$worker[$slots]=''
if ($Group -eq 'overlay'){return $all}
$env:GOOS='linux'
$env:GOARCH='amd64'
$env:CGO_ENABLED='0'
# quota 仅还原 Worker，spread 仅还原旧额度算法。
$builds=@{before=$all;quota=$worker;spread=$quota;after=@{$db=$all[$db];$slots=''};final=@{}}
foreach($version in $builds.Keys){
    $json=@{Replace=$builds[$version]} | ConvertTo-Json -Compress
    [IO.File]::WriteAllText("$dir/$version.json",$json)
    go test "-overlay=$dir/$version.json" -c -o "$dir/bin/$version" ./postgres/integration
    if($LASTEXITCODE){throw "compile $version"}
    Write-Output "$version $((Get-FileHash "$dir/bin/$version").Hash)"
}
