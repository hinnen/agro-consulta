from django.core.management.base import BaseCommand

from produtos.cofrinho_calc_job_util import processar_se_pedido


class Command(BaseCommand):
    help = "Processa pedido de atualização dos cofrinhos fora do PDV."

    def handle(self, *args, **options):
        out = processar_se_pedido()
        self.stdout.write(str(out.get("status") or ""))
