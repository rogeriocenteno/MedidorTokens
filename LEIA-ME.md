# MedidorTokens — Monitor de Tokens e Cotas para Antigravity IDE 2.6.0+

**Versão:** 0.1.5  
**Identificador:** `rogeriocenteno.medidortokens`  
**Autor / Mantenedor:** Rogério Centeno (`rogeriocenteno`)  
**Data da atualização:** 21/12/2026  
**Compatibilidade:** Antigravity IDE 2.6.0 ou superior (com retrocompatibilidade para versões anteriores)  
**Fuso horário:** `America/Sao_Paulo` (`UTC-3`) | **Idioma:** Português do Brasil (`pt-BR`)

---

## O que esta versão inclui?

1. **Correção do Núcleo Antigravity 2.6.0+:** Elimina o erro `Language Server not found`, lendo diretamente os logs de transcript do Antigravity em `~/.gemini/antigravity/brain/`.
2. **Monitoramento de Janelas e Cotas (5h e 7d) com Coleta Automática:**
   - **Sincronização Automática com a IDE (`🔄 Auto`):** Coleta automaticamente do servidor local do Antigravity IDE o e-mail da conta ativa, o plano (`Google AI Pro` ou `Starter Free`), a porcentagem restante (`% Restante`) e os horários exatos de renovação (`resetAt`), mantendo ainda a opção `⚙ Cotas` para ajustes manuais.
   - Agrupamento nativo idêntico à tela do IDE: **Gemini Models** (incluindo **Gemini 4 Neon**, **Gemini 4 Carbon**, **Gemini 4 Helium**, **Gemini 4 Hydrogen**, **Gemini 4 Argon**, variantes sem `"4"`/`XHigh` e **Orchestrator** — `Argon`, `Neon`, `Carbon`, `Helium` e `Hydrogen`) e **Claude and GPT models** (incluindo **Orchestrator (Claude Opus 5.5)** e **Orchestrator (Claude Sonnet 5.5)**).
   - Formato nativo em **`% Restante`** com indicador discreto de **`% Usado`** e indicador `✓` quando sincronizado automaticamente.
   - Contagem regressiva em tempo real com badges visuais para renovação (`resetAt`).
   - Rollover automático de ciclo (renovação contínua de cota sem congelar em 100%).
3. **Suporte Completo a Planos Pro e Free (Starter Quota):**
   - **Google AI Pro:** Janelas semanais e de 5h para **Gemini Models** e **Claude and GPT models**.
   - **Antigravity Starter Quota (Free):** Interface adaptativa que oculta os limites de 5h, exibindo com fidelidade apenas os limites semanais reais do Gemini e Claude/GPT.
   - Alternância com 1 clique entre planos (`★ Pro` <-> `⚡ Starter (Free)`).
4. **Estimativa de Desgaste Dinâmico em Tempo Real:** Acompanha o consumo das cotas entre sincronizações com calibrações matemáticas separadas para plano Pro e Starter Free.
5. **Gestão Dinâmica Multi-Conta:** Permite adicionar novas contas com o botão `+` (via caixa de diálogo nativa), definir o plano e remover contas com o botão `×`.
6. **Interface Completa em Português do Brasil (`pt-BR`):** Todas as datas convertidas para o fuso `America/Sao_Paulo` (`UTC-3`) em formato brasileiro `DD/MM/AAAA`.
7. **Barra de Status Inferior (`Status Bar`):** Exibe o consumo de tokens no rodapé da IDE com atualização contínua e tooltip detalhado.
8. **Relatórios e Exportação CSV:** Janela de estatísticas com filtros rápidos (8, 15, 30 dias ou Tudo) e exportação em `.csv` (UTF-8 com BOM e separador `;` para Excel).

---

## Repositório e versionamento

- **GitHub (Público):** `https://github.com/rogeriocenteno/MedidorTokens` — desenvolvimento em `develop`, versões estáveis e releases em `main`.
- **Open VSX Registry:** `https://open-vsx.org/extension/rogeriocenteno/medidortokens`
- **Release Oficial v0.1.5:** `https://github.com/rogeriocenteno/MedidorTokens/releases/tag/v0.1.5`
- **Guias de versionamento e publicação:** `Git_Implantacao_GitHub.md`, `Git_Rotina_Versionamento.md` e `dist_altimeter_corrigido/Pub_OpenVSX.md` (publicação no Open VSX Registry).
- **Documentação técnica e fluxo de trabalho:** `Inicio.md` e `Plano_Melhorias.md`.

---

## Como instalar (4 opções)

### Forma A: Instalar direto pelo Open VSX / Extensions da IDE (Mais Simples)
1. Abra o **Antigravity IDE** (ou IDE compatível com Open VSX).
2. Abra a aba **Extensions** (`Ctrl + Shift + X`).
3. Pesquise por **`MedidorTokens`** ou **`rogeriocenteno.medidortokens`**.
4. Clique em **Install** e recarregue a janela se solicitado (`Ctrl + Shift + P` → `Developer: Reload Window`).

### Forma B: Instalar o pacote `.vsix` direto pelo Antigravity IDE
1. Abra o **Antigravity IDE**.
2. Abra a aba **Extensions** (`Ctrl + Shift + X`).
3. Clique no menu de três pontos **`...`** (no canto superior direito da barra de extensões) e selecione **`Install from VSIX...`**.
4. Selecione o arquivo **`medidortokens-0.1.5-agy2.6-fix.vsix`**.
5. Recarregue a janela (`Ctrl + Shift + P` → `Developer: Reload Window`).

### Forma C: Instalador automático de 1 clique (Windows)
1. Dê dois cliques em **`instalar_correcao_altimeter.bat`**.
2. O script detecta automaticamente a instalação do MedidorTokens (ou da base anterior), salva backup do arquivo anterior e copia a versão atualizada.
3. No Antigravity IDE, pressione `Ctrl + Shift + P` e execute **`Developer: Reload Window`**.

### Forma D: Substituição manual do arquivo `extension.js`
1. Copie o arquivo `dist_altimeter_corrigido\extension.js`.
2. Cole substituindo o arquivo existente na sua pasta de extensões:
   `%USERPROFILE%\.antigravity-ide\extensions\rogeriocenteno.medidortokens-0.1.5\dist\extension.js`  
   *(ou na pasta correspondente à versão instalada)*.
3. Recarregue a janela do Antigravity IDE (`Ctrl + Shift + P` → `Developer: Reload Window`).

