# Misura riesecuzioni abbinate. Ogni avvio usa una nuova JVM.
param(
    [Parameter(Mandatory)][ValidateRange(1,2147483647)][int]$RunId,
    [ValidateRange(2,100)][int]$Coppie = 6,
    [string]$HopRun = 'C:\Apache\hop\hop-run.bat'
)
$ErrorActionPreference = 'Stop'
$root = Split-Path $PSScriptRoot
$originale = Join-Path $root 'hop\carica_ordini.hwf'
$copia = Join-Path $root ("hop\misura_" + [guid]::NewGuid().ToString('N') + '.hwf')
# Conta il percorso positivo, escludendo l'unico ramo di arresto.
$workflow = [xml](Get-Content -LiteralPath $originale -Raw -Encoding UTF8)
$attese = @($workflow.workflow.actions.action | Where-Object { $_.type -ne 'ABORT' }).Count
if ($Coppie % 2) { throw 'Usare un numero pari di coppie per bilanciare gli ordini.' }

function Read-Registro {
    # Controllo esterno al tempo misurato. Esclude un primo caricamento.
    $sql = @"
SET NOCOUNT ON;
IF NOT EXISTS (SELECT 1 FROM dwh.FactOrdini WHERE run_id=$RunId)
    THROW 51120, 'Scegliere un replay gia pubblicato.', 1;
SELECT COUNT_BIG(*) FROM etl.esecuzioni e
WHERE run_id=$RunId AND workflow='carica_ordini' AND stato='COMPLETATO'
AND tipo_caricamento='RIESECUZIONE' AND numero_errori=0
AND (SELECT COUNT(*) FROM etl.dettaglio_esecuzioni d
     WHERE d.id_esecuzione=e.id_esecuzione AND esito='OK')=$attese;
"@
    $value = & sqlcmd -S 'lpc:.' -E -C -b -h -1 -W -d LOGISTICS_DWH -Q $sql
    if ($LASTEXITCODE -ne 0 -or "$value".Trim() -notmatch '^\d+$') { throw "Controllo SQL fallito. $value" }
    return [long]$value
}

function Invoke-Misura([bool]$attivo, [int]$indice) {
    $file = if ($attivo) { $originale } else { $copia }
    $modo = if ($attivo) { 'ON' } else { 'OFF' }
    Write-Host "Coppia $indice/$Coppie - registro $modo"
    $prima = Read-Registro
    $clock = [Diagnostics.Stopwatch]::StartNew()
    $log = & $HopRun -j tesi-ocel -e DEV -r local -f $file -p "RUN_ID=$RunId" 2>&1
    $clock.Stop()
    $testo = $log -join [Environment]::NewLine
    $wf = [regex]::Matches($testo,'Workflow duration\s*:\s*([\d.,]+)\s+seconds')
    $pl = [regex]::Matches($testo,'registro_etl - Pipeline duration\s*:\s*([\d.,]+)\s+seconds')
    if ($LASTEXITCODE -ne 0 -or $testo -notmatch "Replay $RunId completato" -or
        $wf.Count -ne 1 -or $pl.Count -ne (2 * [int]$attivo) -or $testo -match ' - ERROR:') {
        $log | Select-Object -Last 25 | Out-Host
        throw 'Esecuzione non valida. Misura interrotta.'
    }
    if ((Read-Registro) -ne ($prima + [int]$attivo)) { throw 'Conteggio registro inatteso.' }
    $ms = { param($m) [int](1000 * [double]($m.Groups[1].Value.Replace(',','.'))) }
    [pscustomobject]@{
        Coppia=$indice; Registro=$modo; Processo_ms=$clock.ElapsedMilliseconds
        Workflow_ms=(& $ms $wf[0])
        AvvioLog_ms=$(if ($attivo) { & $ms $pl[0] })
        FineLog_ms=$(if ($attivo) { & $ms $pl[1] })
    }
}

function Get-Mediana($valori) {
    $v = @($valori | Sort-Object)
    $i = [int]($v.Count / 2)
    ($v[$i-1] + $v[$i]) / 2
}

# Workflow Log filtra per percorso. La copia identica esclude solo registro_etl.
[IO.File]::Copy($originale,$copia,$false)
try {
    # Coppia zero esclusa dalle statistiche per stabilizzare le cache del sistema.
    $righe = foreach ($i in 0..$Coppie) {
        Invoke-Misura ($i % 2 -eq 0) $i
        Invoke-Misura ($i % 2 -ne 0) $i
    }
} finally {
    Remove-Item -LiteralPath $copia
}
$righe | Format-Table -AutoSize | Out-Host
$on = @($righe | Where-Object { $_.Coppia -gt 0 -and $_.Registro -eq 'ON' })
$off = @($righe | Where-Object { $_.Coppia -gt 0 -and $_.Registro -eq 'OFF' })
foreach ($campo in 'Workflow_ms','Processo_ms') {
    $delta = for ($i=0; $i -lt $Coppie; $i++) { $on[$i].$campo - $off[$i].$campo }
    [pscustomobject]@{
        Misura=$campo; Mediana_OFF=(Get-Mediana $off.$campo); Mediana_ON=(Get-Mediana $on.$campo)
        Delta_mediano=(Get-Mediana $delta); Min_delta=($delta | Measure-Object -Minimum).Minimum
        Max_delta=($delta | Measure-Object -Maximum).Maximum
    }
}
