[CmdletBinding()]
param([ValidateSet('Conferir', 'Enviar', 'Verificar')][string]$Acao = 'Conferir')

$ErrorActionPreference = 'Stop'
$Repo = Split-Path -Parent $PSScriptRoot
$Base = 'e873ff13b4e9d932eb89d8f35f7c915a84f41c1c'
$Corte = 'feaabd7d523a6b942d4087e33c14cd8fbf4af241'
$Arvore = 'd781278babf1aaa13cd13130ba9af7c2c0ad07b4'
$VersaoBase = '27.26.329'
$Versao = '27.26.332'
$Ref = 'refs/heads/producao'
$Loja = 'https://www.sistvale.com.br'

function Git {
    & git.exe -C $Repo @args
    if ($LASTEXITCODE -ne 0) { throw "Git falhou: $args" }
}

function Obter-Remoto {
    (Git ls-remote --exit-code origin $Ref).Split("`t")[0]
}

function Ler-VersaoLoja {
    $health = Invoke-WebRequest -UseBasicParsing -Uri "$Loja/healthz" -TimeoutSec 10
    if ($health.StatusCode -ne 200 -or $health.Content.Trim() -ne 'ok') { throw '/healthz inesperado' }
    $nonce = [guid]::NewGuid().ToString('N')
    $pdv = Invoke-WebRequest -UseBasicParsing -Uri "$Loja/pdv/?_cutover=$nonce" -TimeoutSec 10
    $v = [regex]::Match($pdv.Content, 'name="agro-app-version"\s+content="([^"]+)"').Groups[1].Value
    if ($pdv.StatusCode -ne 200 -or -not $v) { throw 'PDV sem versao publica' }
    $v
}

if ((Git show -s --format=%P $Corte) -ne $Base -or (Git rev-parse "$Corte^{tree}") -ne $Arvore -or
    (Git show "${Corte}:VERSION") -ne $Versao) {
    throw 'Commit diferente do corte testado.'
}
if ((Git remote get-url origin) -notin @('https://github.com/hinnen/agro-consulta', 'https://github.com/hinnen/agro-consulta.git')) {
    throw 'Remoto origin diferente de hinnen/agro-consulta.'
}
if ($Acao -ne 'Verificar') {
    if ((Obter-Remoto) -ne $Base -or (Ler-VersaoLoja) -ne $VersaoBase) {
        throw 'A loja mudou de base; nao enviar.'
    }
    if ($Acao -eq 'Conferir') {
        Git diff --name-status $Base $Corte
        Write-Output "CONFERIR_OK corte=$Corte base=$Base PDV=$VersaoBase; nenhum push."
        return
    }
    # Executar apenas com nova frase e senha da loja na mesma mensagem do Renan.
    Git push origin "${Corte}:${Ref}"
}
if ((Obter-Remoto) -ne $Corte) { throw "A branch da loja nao aponta para $Corte." }

Write-Output "Aguardando /healthz e PDV v$Versao. No Render, confira Live para $Corte."
$limite = (Get-Date).AddMinutes(12)
do {
    try { $atual = Ler-VersaoLoja } catch { $atual = '' }
    if ($atual -eq $Versao) {
        if ((Obter-Remoto) -ne $Corte) { throw 'Outro commit chegou na loja; conferir Render.' }
        Write-Output "HEALTH_OK PDV=v$Versao. Confirme o hash Live no Render; Ctrl+F5 apos concluir vendas."
        return
    }
    Start-Sleep -Seconds 10
} while ((Get-Date) -lt $limite)
throw 'Render ainda nao confirmado. Consulte o deploy; nao repita o push. Use -Acao Verificar.'
