[CmdletBinding()]
param(
    [ValidateSet('Conferir', 'Enviar', 'Voltar', 'Verificar')]
    [string]$Acao = 'Conferir'
)

$ErrorActionPreference = 'Stop'
$Base = '7d9c238d2d221f8b23243550b78655119dad5bb0'
$Corte = 'e873ff13b4e9d932eb89d8f35f7c915a84f41c1c'
$Arvore = '9508bf38d104743888a400f2c1dac7337ed3c1d2'
$Ref = 'refs/heads/producao'
$Loja = 'https://www.sistvale.com.br'
$Repo = Split-Path -Parent $PSScriptRoot

function Git {
    & git.exe -C $Repo @args
    if ($LASTEXITCODE -ne 0) { throw "Git falhou: $args" }
}

function Obter-Remoto {
    (Git ls-remote --exit-code origin $Ref).Split("`t")[0]
}

function Ler-Loja {
    $nonce = [guid]::NewGuid().ToString('N')
    $headers = @{ 'Cache-Control' = 'no-cache' }
    $health = Invoke-WebRequest -UseBasicParsing -Uri "$Loja/healthz" -Headers $headers -TimeoutSec 10
    if ($health.StatusCode -ne 200 -or $health.Content.Trim() -ne 'ok') { throw '/healthz inesperado' }
    $pdv = Invoke-WebRequest -UseBasicParsing -Uri "$Loja/pdv/?_cutover=$nonce" -Headers $headers -TimeoutSec 10
    $versao = [regex]::Match($pdv.Content, 'name="agro-app-version"\s+content="([^"]+)"').Groups[1].Value
    if ($pdv.StatusCode -ne 200 -or -not $versao) { throw 'PDV sem versao publica' }
    $versao
}

if ((Git show -s --format=%P $Corte) -ne $Base -or (Git rev-parse "$Corte^{tree}") -ne $Arvore -or
    (Git show "${Corte}:VERSION") -ne '27.26.329') {
    throw 'Commit local diferente do corte testado.'
}
if ((Git remote get-url origin) -notin @('https://github.com/hinnen/agro-consulta', 'https://github.com/hinnen/agro-consulta.git')) {
    throw 'Remoto origin diferente de hinnen/agro-consulta.'
}

$remoto = Obter-Remoto
if ($Acao -eq 'Conferir') {
    if ($remoto -ne $Base) { throw "Base da loja mudou: $remoto. Reconfira o corte." }
    $versao = Ler-Loja
    if ($versao -ne '27.26.325') { throw "Versao no PDV diferente da base: $versao" }
    Git diff --name-status $Base $Corte
    Write-Output "CONFERIR_OK corte=$Corte base=$Base PDV=$versao; nenhum push."
    return
}

if ($Acao -eq 'Enviar') {
    # Executar apenas com frase e senha da loja na mesma mensagem do Renan.
    if ($remoto -ne $Base -or (Ler-Loja) -ne '27.26.325') { throw 'Loja saiu da base; nao enviar.' }
    Git push origin "${Corte}:${Ref}"
    $esperado = '27.26.329'
    $publicado = $Corte
} elseif ($Acao -eq 'Voltar') {
    # Executar apenas com autorizacao de volta da loja.
    if ($remoto -ne $Corte) { throw "Loja nao esta no corte: $remoto. Nao desfazer outra entrega." }
    $arvoreBase = Git rev-parse "$Base^{tree}"
    $volta = Git commit-tree $arvoreBase -p $Corte -m 'revert(loja): restaura v27.26.325 antes de Foto e Delivery'
    if ((Git rev-parse "$volta^{tree}") -ne $arvoreBase -or (Git show -s --format=%P $volta) -ne $Corte) {
        throw 'Arvore ou pai da volta incorretos.'
    }
    Git push origin "${volta}:${Ref}"
    $esperado = '27.26.325'
    $publicado = $volta
} else {
    if ($remoto -eq $Corte) {
        $esperado = '27.26.329'
    } elseif ($remoto -eq $Base -or
        ((Git show -s --format=%P $remoto) -eq $Corte -and (Git rev-parse "$remoto^{tree}") -eq (Git rev-parse "$Base^{tree}"))) {
        $esperado = '27.26.325'
    } else {
        throw "Remoto diferente da base, do corte ou da volta: $remoto."
    }
    $publicado = $remoto
}

Write-Output "Git: $publicado. Aguardando /healthz e PDV v$esperado no Render."
$limite = (Get-Date).AddMinutes(12)
do {
    try { $versao = Ler-Loja } catch { $versao = '' }
    if ($versao -eq $esperado) {
        if ((Obter-Remoto) -ne $publicado) { throw 'Outro commit chegou na loja durante a espera; conferir Render.' }
        Write-Output "HEALTH_OK PDV=v$versao. Confirme no Render o deploy Live do hash $publicado."
        Write-Output 'No PDV da loja, espere concluir qualquer venda em andamento e use Ctrl+F5.'
        return
    }
    Start-Sleep -Seconds 10
} while ((Get-Date) -lt $limite)
throw "Git: $publicado; Render ainda nao confirmado. Consulte o deploy; nao repita o push. Use -Acao Verificar."
