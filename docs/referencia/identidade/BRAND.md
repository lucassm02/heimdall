# Sentry

**AI Execution Gateway**

*Trust the agent. Control the execution.*

## O que o nome comunica

Sentry é um gateway de execução supervisionada para agentes de IA. O agente solicita uma operação. As políticas do operador definem quando ela pode seguir, quando precisa de aprovação humana e quando deve ser bloqueada. O histórico permite reconstruir o que foi executado e quem autorizou.

Em inglês, *sentry* significa sentinela. O nome remete à supervisão de cada operação solicitada pelo agente. Escreva **Sentry**, com inicial maiúscula. Na primeira apresentação do produto, use o descritor **AI Execution Gateway** abaixo do nome. Em materiais em português, a tradução do slogan é *Confie no agente. Controle a execução.*

## Símbolo e cor

A torre de vigia reúne duas ideias do produto. No alto, a janela contínua representa o posto de onde a sentinela observa as operações. Na base, um portal recortado na silhueta marca a passagem das ações autorizadas. A cobertura e o corpo compartilham a mesma perspectiva, com a face direita em sombra. Ao redimensionar, preserve a faixa escura da janela e a abertura do portal.

| Cor | Hex | Aplicação |
| --- | --- | --- |
| Azul profundo | `#142338` | Janela de observação e nome sobre fundo claro |
| Ciano | `#38BDF8` | Face direita da cobertura e montantes da janela |
| Ciano claro | `#83E4FF` | Faces iluminadas da torre |
| Azul petróleo | `#1596C7` | Face em sombra na base |
| Azul de fundo | `#0B1626` | Fundo da assinatura principal |
| Branco azulado | `#F5F8FC` | Nome sobre fundo escuro e fundo da versão clara |
| Azul acinzentado | `#AEC1D5` | Descritor sobre fundo escuro |
| Grafite azulado | `#475569` | Descritor sobre fundo claro |

## Escolha da assinatura

| Situação | Arquivo no pacote | Tamanho sugerido em tela |
| --- | --- | --- |
| Cabeçalho, documentação ou abertura de apresentação | `sentry-horizontal-dark` (principal) ou `sentry-horizontal-light` | A partir de 288 px de largura |
| Capa ou área central de um painel | `sentry-vertical-dark` ou `sentry-vertical-light` | A partir de 216 px de largura |
| Avatar, menu recolhido ou botão que já identifica o produto | `sentry-icon-transparent` | A partir de 24 px de largura |
| Aba do navegador | `favicon.svg` ou `favicon.ico` | 16, 32 ou 48 px |

As assinaturas incluem um fundo sólido e margem interna. Em uma página com a mesma cor, a margem se integra ao layout. O ícone isolado tem fundo externo transparente. Reserve ao redor dele pelo menos um quarto da largura da torre como área livre, exceto no favicon. Quando o descritor ficar pequeno demais para leitura, use o símbolo isolado.

## Tipografia e composição

O nome usa **Segoe UI Bold** e o descritor usa **Segoe UI Regular**. Os SVGs das assinaturas trazem as letras em curvas para manter a composição em computadores com outras fontes. Em páginas e interfaces, use a família `"Segoe UI", system-ui, sans-serif`.

Em capas, use o slogan como uma frase independente abaixo da assinatura, fora da margem do logo. Mantenha as duas frases e a pontuação original. Em ícones de navegação e avatares, use apenas a torre.

## Arquivos e publicação

- **svg/** contém as quatro assinaturas e a torre isolada. Prefira os vetores na web e para ampliação.
- **png/** contém as mesmas composições. As horizontais medem 1080 × 432 px, as verticais 1080 × 864 px e o ícone 512 × 512 px.
- **favicon/** contém o SVG, um ICO com três resoluções e os PNGs individuais de 16, 32 e 48 px.

Para instalar o favicon, copie a pasta `favicon/` para a raiz pública do site e inclua no `<head>`:

```html
<link rel="icon" href="/favicon/favicon.ico" sizes="16x16 32x32 48x48">
<link rel="icon" href="/favicon/favicon.svg" type="image/svg+xml" sizes="any">
```

Quando a assinatura identificar o produto sozinha, use o texto alternativo `Sentry — AI Execution Gateway`. Se o mesmo nome já estiver escrito ao lado do ícone, use `alt=""` na imagem para evitar leitura duplicada.
