# Copia a sessao do Zap. Nao apaga, nao pede QR, nao reinicia a ponte.
# Rodar so quando o Renan autorizar o QR, antes de trocar a sessao.
$ErrorActionPreference = "Stop"
$auth = Join-Path $PSScriptRoot "auth"
if (-not (Test-Path $auth)) { throw "Nao achei a pasta auth." }
$stamp = Get-Date -Format "yyyyMMdd-HHmmss"
$dest = "C:\AgroWhatsApp\Dados\auth-antes-qr-$stamp"
New-Item -ItemType Directory -Path $dest -Force | Out-Null
Copy-Item -Path (Join-Path $auth "*") -Destination $dest -Recurse -Force
Write-Output "Copia em $dest"
Write-Output "Auth original continua. QR ainda nao foi pedido."
