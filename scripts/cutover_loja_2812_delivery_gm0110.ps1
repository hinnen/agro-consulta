[CmdletBinding()]
param([ValidateSet('Conferir', 'Enviar', 'Voltar', 'Verificar')][string]$Acao = 'Conferir')

$ErrorActionPreference = 'Stop'
$Repo = Split-Path -Parent $PSScriptRoot
$Base = '2eb45c723321c5f2b76f820544bc746459710848'
$Corte = '4ed1140c5e3e2baf105ae650a5c62a12fe620f87'
$Arvore = '626a21ef05e0098e1064e206df0503f8f07ba0af'
$Volta = '8b23fc917aaee9d08c943abe862b92c211bdcedf'
$ArvoreVolta = '2875eea2178704179c15127c1e820d637e1291b2'
$VersaoBase = '27.26.335'
$Versao = '27.26.336'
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

if ((Git show -s --format=%P $Corte) -ne $Base -or
    (Git rev-parse "$Corte^{tree}") -ne $Arvore -or
    (Git show "${Corte}:VERSION") -ne $Versao -or
    (Git show -s --format=%P $Volta) -ne $Corte -or
    (Git rev-parse "$Volta^{tree}") -ne $ArvoreVolta -or
    (Git show "${Volta}:VERSION") -ne $VersaoBase) {
    throw 'Commit diferente do corte testado.'
}
if ((Git remote get-url origin) -notin @('https://github.com/hinnen/agro-consulta', 'https://github.com/hinnen/agro-consulta.git')) {
    throw 'Remoto origin diferente de hinnen/agro-consulta.'
}

$arquivos = @(Git diff --name-only $Base $Corte)
$proibidos = $arquivos | Where-Object { $_ -match '(^|/)migrations/|models\.py$|settings\.py$|^electron/' }
if ($proibidos) { throw "Corte leva arquivo proibido: $proibidos" }
$esperados = @(
    'VERSION',
    'produtos/catalogo_delivery_util.py',
    'produtos/lista_delivery_util.py',
    'produtos/templates/produtos/produtos_lista_delivery.html',
    'produtos/tests_lista_delivery.py',
    'produtos/views_lista_delivery.py'
)
$diffEsperado = Compare-Object ($arquivos | Sort-Object) ($esperados | Sort-Object)
if ($diffEsperado) { throw 'Lista de arquivos do corte diferente do combinado.' }

if ($Acao -eq 'Conferir') {
    if ((Obter-Remoto) -ne $Base -or (Ler-VersaoLoja) -ne $VersaoBase) {
        throw 'A loja mudou de base; nao enviar.'
    }
    Git diff --name-status $Base $Corte
    Write-Output "CONFERIR_OK corte=$Corte base=$Base volta=$Volta PDV=$VersaoBase alvo=$Versao; nenhum push."
    return
}

if ($Acao -eq 'Enviar') {
    # Executar apenas com nova frase e senha da loja na mesma mensagem do Renan.
    if ((Obter-Remoto) -ne $Base -or (Ler-VersaoLoja) -ne $VersaoBase) {
        throw 'A loja mudou de base; nao enviar.'
    }
    Git push origin "${Corte}:${Ref}"
}

if ($Acao -eq 'Voltar') {
    # Executar apenas com autorizacao de volta da loja.
    if ((Obter-Remoto) -ne $Corte) { throw 'Loja nao esta neste corte; nao desfazer outra entrega.' }
    Git push origin "${Volta}:${Ref}"
    Write-Output "VOLTA_OK volta=$Volta base=$Base. Confira /healthz e PDV v$VersaoBase."
    return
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
