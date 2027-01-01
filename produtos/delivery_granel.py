def calcular(d, preco):
    """Preço inteiro em centavos por kg, entrada em gramas ou centavos."""
    n, modo = d.get('entrada'), d.get('modo')
    if type(n) is not int or n <= 0 or type(preco) is not int or preco <= 0:
        raise ValueError('Quantidade inválida.')
    if type(d.get('preco_centavos')) is not int or d['preco_centavos'] != preco:
        raise ValueError('O preço por kg mudou. Refaça a escolha.')
    if modo == 'g' and 500 <= n <= 99000 and n % 100 == 0:
        return n, (n * preco + 500) // 1000
    if modo == 'brl' and preco <= n*2 and n <= 99*preco:
        g = max(500, (1000*n - 500 + preco-1)//preco)
        return g, n
    raise ValueError('Granel: mínimo de 500 g. Por peso use passos de 100 g. Máximo de 99 kg.')


def conferir_pesagem(medida, preco, real, passo=1):
    """Revalidar no servidor a leitura da balança, em gramas."""
    g, alvo = calcular(medida,preco)
    if type(passo) is not int or passo < 1 or type(real) is not int:
        raise ValueError("Leitura inválida.")
    esperado = ((g+passo-1)//passo)*passo if medida['modo']=='brl' else g
    if real != esperado or real % passo or real>99000:
        raise ValueError("Confira a pesagem antes de prosseguir.")
    bruto=(real*preco+500)//1000
    return dict(gramas=real, bruto_centavos=bruto, desconto_centavos=bruto-alvo, valor_centavos=alvo)
