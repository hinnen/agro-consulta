[CmdletBinding()]
param([ValidateSet('Conferir', 'Enviar', 'Voltar', 'Verificar')][string]$Acao = 'Conferir')

$ErrorActionPreference = 'Stop'
$Repo = Split-Path -Parent $PSScriptRoot
$LojaBase = '67e96cc1f070945420c59313214ccbb6badc6566'
$Meio = '1eb6cef1f08bdf3552d154984a2d39f14150de80'
$Corte = '2eb45c723321c5f2b76f820544bc746459710848'
$Arvore = '2875eea2178704179c15127c1e820d637e1291b2'
$Volta = '53a31b671b2c2d80d8377b50b1ec0df4438e1a8d'
$ArvoreVolta = 'bfccbbea4a6bdb1fe1b6b47be9087a1c2f3759b0'
$VersaoLoja = '27.26.333'
$Versao = '27.26.335'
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

if ((Git show -s --format=%P $Meio) -ne $LojaBase -or
    (Git show -s --format=%P $Corte) -ne $Meio -or
    (Git rev-parse "$Corte^{tree}") -ne $Arvore -or
    (Git show "${Meio}:VERSION") -ne '27.26.334' -or
    (Git show "${Corte}:VERSION") -ne $Versao -or
    (Git show -s --format=%P $Volta) -ne $Corte -or
    (Git rev-parse "$Volta^{tree}") -ne $ArvoreVolta -or
    (Git show "${Volta}:VERSION") -ne $VersaoLoja) {
    throw 'Commit diferente do corte testado.'
}
if ((Git remote get-url origin) -notin @('https://github.com/hinnen/agro-consulta', 'https://github.com/hinnen/agro-consulta.git')) {
    throw 'Remoto origin diferente de hinnen/agro-consulta.'
}

if ($Acao -eq 'Conferir') {
    if ((Obter-Remoto) -ne $LojaBase -or (Ler-VersaoLoja) -ne $VersaoLoja) {
        throw 'A loja mudou de base; nao enviar.'
    }
    Git diff --name-status $LojaBase $Corte
    Write-Output "CONFERIR_OK corte=$Corte meio=$Meio base=$LojaBase volta=$Volta PDV=$VersaoLoja alvo=$Versao; nenhum push."
    return
}

if ($Acao -eq 'Enviar') {
    # Executar apenas com nova frase e senha da loja na mesma mensagem do Renan.
    if ((Obter-Remoto) -ne $LojaBase -or (Ler-VersaoLoja) -ne $VersaoLoja) {
        throw 'A loja mudou de base; nao enviar.'
    }
    Git push origin "${Corte}:${Ref}"
}

if ($Acao -eq 'Voltar') {
    # Executar apenas com autorizacao de volta da loja.
    if ((Obter-Remoto) -ne $Corte) { throw 'Loja nao esta neste corte; nao desfazer outra entrega.' }
    Git push origin "${Volta}:${Ref}"
    Write-Output "VOLTA_OK volta=$Volta base=$LojaBase. Confira /healthz e PDV v$VersaoLoja."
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
