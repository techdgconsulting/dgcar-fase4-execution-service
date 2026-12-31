import base64, json, os, pathlib, random, subprocess, tempfile, time, urllib.parse, urllib.request, urllib.error, uuid

root=pathlib.Path(__file__).resolve().parent
class Ambiente:
    K=['kubectl','--kubeconfig',os.environ['DGCAR_KUBECONFIG'],'--context',os.environ['DGCAR_CONTEXT']]
    NS=os.environ['DGCAR_NAMESPACE']
    @staticmethod
    def run(*args):
        return subprocess.run([*Ambiente.K,*args],text=True,capture_output=True,check=True,timeout=45).stdout
    @staticmethod
    def post(base,path,body,token,key):
        headers={'Content-Type':'application/json','Authorization':'Bearer '+token,'Idempotency-Key':key}
        req=urllib.request.Request(base+path,data=json.dumps(body).encode(),headers=headers,method='POST')
        try:
            with urllib.request.urlopen(req,timeout=8) as response:return response.status,response.read().decode()
        except urllib.error.HTTPError as error:return error.code,error.read().decode()
v=Ambiente()
temporary=tempfile.TemporaryDirectory(prefix='dgcar-bdd-')
subprocess.run(['javac','-d',temporary.name,str(root/'TokenFase4.java')],check=True,capture_output=True)
def token(perfil, cliente=None):
    args=['java','-cp',temporary.name,'TokenFase4',os.environ['DGCAR_TEST_PRIVATE_KEY'],perfil]
    if cliente: args.append(str(cliente))
    return subprocess.run(args,check=True,capture_output=True,text=True).stdout
def sql(db,query):
    if os.environ.get('DGCAR_DATABASE_MODE')=='aws':
        secrets={'catalog-http':'catalog-conexoes','billing':'billing-conexoes','os':'os-conexoes'}
        if db not in secrets:raise ValueError('SQL service has no AWS connection mapping')
        encoded=json.loads(v.run('-n',v.NS,'get','secret',secrets[db],'-o','json'))['data']
        connection={name:base64.b64decode(value).decode() for name,value in encoded.items()}
        jdbc=connection['jdbc-url']
        if not jdbc.startswith('jdbc:postgresql://'):raise ValueError('Invalid PostgreSQL JDBC URL')
        parsed=urllib.parse.urlparse(jdbc.removeprefix('jdbc:'))
        if not parsed.hostname or not parsed.path.strip('/') or parsed.username or parsed.password:raise ValueError('Incomplete or unexpected PostgreSQL JDBC URL')
        query_params=urllib.parse.parse_qs(parsed.query)
        env=os.environ.copy()
        env.update({'PGHOST':parsed.hostname,'PGPORT':str(parsed.port or 5432),'PGDATABASE':parsed.path.strip('/'),'PGUSER':connection['db-user'],'PGPASSWORD':connection['db-password'],'PGSSLMODE':query_params.get('sslmode',['require'])[0]})
        result=subprocess.run(['docker','run','--rm','--network','host','--env','PGHOST','--env','PGPORT','--env','PGDATABASE','--env','PGUSER','--env','PGPASSWORD','--env','PGSSLMODE','postgres:16-alpine','psql','-X','-A','-t','-v','ON_ERROR_STOP=1','-c',query],text=True,capture_output=True,check=True,timeout=45,env=env)
        return result.stdout.strip()
    return v.run('-n',v.NS,'exec','deployment/'+db+'-db-persistente','--','psql','-U','dgcar','-d','dgcar','-At','-v','ON_ERROR_STOP=1','-c',query).strip()
def wait(fn, message, seconds=100):
    deadline=time.monotonic()+seconds
    while time.monotonic()<deadline:
        result=fn()
        if result: return result
        time.sleep(2)
    raise RuntimeError(message)
def get(port,path,t):
    req=urllib.request.Request('http://127.0.0.1:'+str(port)+path,headers={'Authorization':'Bearer '+t})
    try:
        with urllib.request.urlopen(req,timeout=8) as r:return r.status,json.load(r)
    except urllib.error.HTTPError as e:return e.code,None
def post(port,path,data,t,expected):
    code,body=v.post('http://127.0.0.1:'+str(port),path,data,t,str(uuid.uuid4()))
    if code!=expected:raise RuntimeError(path+' retornou '+str(code)+' (esperado '+str(expected)+')')
    return json.loads(body) if body else {}
def patch(port,path,t,expected):
    req=urllib.request.Request('http://127.0.0.1:'+str(port)+path,data=b'',headers={'Authorization':'Bearer '+t,'Idempotency-Key':str(uuid.uuid4())},method='PATCH')
    try:
        with urllib.request.urlopen(req,timeout=8) as response:code=response.status
    except urllib.error.HTTPError as error:code=error.code
    if code!=expected:raise RuntimeError(path+' retornou '+str(code)+' (esperado '+str(expected)+')')
operator=token('ATENDENTE'); mechanic=token('MECANICO')
digits=[random.randrange(10) for _ in range(9)]
for size in (9,10):
    check=sum(digits[i]*(size+1-i) for i in range(size))*10%11
    digits.append(0 if check==10 else check)
cpf=''.join(map(str,digits)); ref=random.randrange(100000000,999999999)
cenario=os.environ.get('DGCAR_CENARIO','principal')
if cenario not in ('principal','faltapecas-cancelamento','recusa','entrega'):raise ValueError('Cenário inválido')
forwards=[]
try:
    aws_services={'os-api':'os','catalog-http':'catalog'} if os.environ.get('DGCAR_DATABASE_MODE')=='aws' else {}
    for service,local,remote in [('customer',18083,8083),('os-api',18080,8080),('execution',18081,8081),('billing',18084,8084),('catalog-http',18086,8086)]:
        target=aws_services.get(service,service)
        process=subprocess.Popen([*v.K,'-n',v.NS,'port-forward','service/'+target,f'{local}:{remote}'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
        forwards.append((service,process))
    time.sleep(4)
    for service,process in forwards:
        if process.poll() is not None:raise RuntimeError('kubectl port-forward failed for service '+service)
    estoque_inicial=1 if cenario=='faltapecas-cancelamento' else 10
    sql('catalog-http',f"INSERT INTO catalog_itens(tipo,referencia_id,versao) VALUES ('PECA',{ref},1),('SERVICO',{ref},1); INSERT INTO catalog_item_versoes(tipo,referencia_id,versao,descricao,preco_unitario,ativo) VALUES ('PECA',{ref},1,'Peca teste',20.30,true),('SERVICO',{ref},1,'Servico teste',70.00,true); INSERT INTO catalog_pecas(id,quantidade_estoque) VALUES ({ref},{estoque_inicial})")
    cliente=post(18083,'/v1/clientes',{'documento':cpf,'nome':'Cliente fase 4','email':'fase4-'+uuid.uuid4().hex+'@example.com'},operator,201)['id']
    veiculo=post(18083,'/v1/veiculos',{'clienteId':cliente,'placa':'FAS'+str(random.randrange(1000,10000)),'marca':'Teste','modelo':'Teste','ano':2020},operator,201)['id']
    client_token=token('CLIENTE',cliente)
    print('BDD:ambiente',flush=True)
    abertura=post(18080,'/v1/ordens',{'clienteId':cliente,'veiculoId':veiculo},operator,201)
    osid=abertura['osId']; saga=abertura['sagaId']; print('BDD:aberta',flush=True)
    patch(18080,'/v1/ordens/'+osid+'/iniciar-diagnostico',mechanic,202)
    print('BDD:diagnostico-solicitado',flush=True)
    ultima_resposta={}
    def pending():
        code,body=get(18081,'/v1/ordens/'+osid+'/diagnosticos',mechanic)
        ultima_resposta['http']=str(code)
        ultima_resposta['pendentes']=str(len(body.get('pendentes',[]))) if code==200 and isinstance(body,dict) else 'n/a'
        ultima_resposta['chaves']=','.join(sorted(body.keys())) if code==200 and isinstance(body,dict) else 'n/a'
        return body['pendentes'][0]['operacaoId'] if code==200 and body['pendentes'] else None
    try:
        diagnostico=wait(pending,'Diagnóstico não recebido')
    except RuntimeError:
        print('DIAG:execution='+','.join(f'{key}={value}' for key,value in sorted(ultima_resposta.items())),flush=True)
        print('DIAG:os_status='+sql('os',f"SELECT status FROM os_ordens WHERE id='{osid}'"),flush=True)
        print('DIAG:saga='+sql('os',f"SELECT coalesce(etapa,'') || ':' || coalesce(solicitacao_execucao::text,'') FROM os_sagas WHERE id='{saga}'"),flush=True)
        print('DIAG:outbox_types='+sql('os',f"SELECT coalesce(string_agg(tipo, ',' ORDER BY tipo),'') FROM os_outbox WHERE saga_id='{saga}'"),flush=True)
        raise
    post(18081,'/v1/diagnosticos/'+diagnostico+'/resultado',{'observacao':'Trocar peça','itens':[{'tipo':'PECA','referenciaId':ref,'quantidade':2},{'tipo':'SERVICO','referenciaId':ref,'quantidade':1}]},mechanic,201)
    orcamento=wait(lambda:sql('billing',f"SELECT id FROM billing_orcamentos WHERE os_id='{osid}'"),'Orçamento não gerado')
    wait(lambda:sql('os',f"SELECT 1 FROM os_sagas WHERE id='{saga}' AND etapa='APROVACAO'"),'Saga não aguardou aprovação')
    post(18084,'/v1/orcamentos/'+orcamento+'/decisao',{'decisao':'APROVADO','versao':1},client_token,201)
    if cenario=='faltapecas-cancelamento':
        wait(lambda:sql('os',f"SELECT 1 FROM os_ordens WHERE id='{osid}' AND status='AGUARDANDO_PECAS'"),'OS não aguardou peças')
        if sql('catalog-http',f"SELECT quantidade_estoque || ':' || quantidade_reservada FROM catalog_pecas WHERE id={ref}")!='1:0':raise RuntimeError('A reserva parcial não deveria ocorrer')
        print('FALHAS:estoque-insuficiente',flush=True)
        reposicao={'operacaoId':str(uuid.uuid4()),'quantidade':9}
        if post(18086,f'/v1/estoque/{ref}/reposicoes',reposicao,operator,200).get('repeticao') is not False:raise RuntimeError('Primeira reposição não aplicada')
        if post(18086,f'/v1/estoque/{ref}/reposicoes',reposicao,operator,200).get('repeticao') is not True:raise RuntimeError('Reposição duplicada não reconhecida')
        print('FALHAS:reposicao-idempotente',flush=True)
    operation=wait(lambda:sql('os',f"SELECT solicitacao_execucao FROM os_sagas WHERE id='{saga}' AND etapa='EXECUCAO'"),'Execução não iniciada')
    reserved=sql('catalog-http',f"SELECT quantidade_reservada FROM catalog_pecas WHERE id={ref}")
    if reserved!='2':raise RuntimeError('Reserva integral não confirmada')
    print('BDD:execucao',flush=True)
    if cenario=='faltapecas-cancelamento':
        post(18080,'/v1/ordens/'+osid+'/diagnostico-complementar',{'motivo':'Diagnóstico complementar de teste'},operator,202)
        complementar=wait(pending,'Diagnóstico complementar não recebido')
        post(18081,'/v1/diagnosticos/'+complementar+'/resultado',{'observacao':'Necessidade complementar','itens':[{'tipo':'PECA','referenciaId':ref,'quantidade':9}]},mechanic,201)
        segundo=wait(lambda:sql('billing',f"SELECT id FROM billing_orcamentos WHERE os_id='{osid}' AND id<>{orcamento} ORDER BY id DESC LIMIT 1"),'Orçamento complementar não gerado')
        wait(lambda:sql('os',f"SELECT 1 FROM os_sagas WHERE id='{saga}' AND etapa='APROVACAO' AND orcamento_esperado_id={segundo}"),'Saga não aguardou aprovação complementar')
        versao=int(sql('billing',f"SELECT versao FROM billing_orcamentos WHERE id={segundo}"))
        post(18084,'/v1/orcamentos/'+segundo+'/decisao',{'decisao':'APROVADO','versao':versao},client_token,201)
        wait(lambda:sql('os',f"SELECT 1 FROM os_ordens o JOIN os_sagas s ON s.ordem_id=o.id WHERE o.id='{osid}' AND o.status='AGUARDANDO_PECAS' AND s.complemento=true"),'Complemento não aguardou peças')
        if sql('catalog-http',f"SELECT quantidade_estoque || ':' || quantidade_reservada FROM catalog_pecas WHERE id={ref}")!='10:2':raise RuntimeError('Reserva original não preservada')
        print('FALHAS:complemento-sem-estoque',flush=True)
        operator=token('ATENDENTE')
        cancellation_id=str(uuid.uuid4()); path='/v1/ordens/'+osid+'/cancelamento'; body={'motivo':'Cancelamento de teste da Saga'}
        status,_=v.post('http://127.0.0.1:18080',path,body,operator,cancellation_id)
        if status not in (201,202):raise RuntimeError('Cancelamento retornou '+str(status))
        status,_=v.post('http://127.0.0.1:18080',path,body,operator,cancellation_id)
        if status!=200:raise RuntimeError('Repetição do cancelamento retornou '+str(status))
        wait(lambda:sql('os',f"SELECT 1 FROM os_ordens WHERE id='{osid}' AND status='CANCELADA'"),'Cancelamento não concluído')
        if sql('catalog-http',f"SELECT quantidade_estoque || ':' || quantidade_reservada FROM catalog_pecas WHERE id={ref}")!='10:0':raise RuntimeError('Reserva não foi compensada')
        print('FALHAS:cancelamento-compensado',flush=True)
        raise SystemExit(0)
    post(18081,'/v1/execucoes/'+operation+'/conclusao',{'observacao':'Reparo concluído','pecasUtilizadas':[{'pecaId':ref,'quantidade':1}]},mechanic,201)
    wait(lambda:sql('os',f"SELECT 1 FROM os_ordens WHERE id='{osid}' AND status='AGUARDANDO_PAGAMENTO'"),'Cobrança não concluída')
    if sql('catalog-http',f"SELECT quantidade_estoque || ':' || quantidade_reservada FROM catalog_pecas WHERE id={ref}")!='9:0':raise RuntimeError('Baixa ou liberação de estoque incorreta')
    if sql('billing',f"SELECT status || ':' || valor FROM billing_cobrancas WHERE orcamento_id={orcamento}")!='APURADA:90.30':raise RuntimeError('Cobrança apurada incorreta')
    print('BDD:cobranca',flush=True)
    operator=token('ATENDENTE')
    if cenario=='recusa':
        op=str(uuid.uuid4()); path='/v1/ordens/'+osid+'/pagamentos'; body={'resultadoSimulado':'rejected'}
        status,_=v.post('http://127.0.0.1:18080',path,body,operator,op)
        if status!=202:raise RuntimeError('Tentativa recusada retornou '+str(status))
        wait(lambda:sql('os',f"SELECT 1 FROM os_tentativas_pagamento WHERE operacao_id='{op}' AND status='RECUSADO'"),'Recusa não retornou à Saga')
        if sql('os',f"SELECT status FROM os_ordens WHERE id='{osid}'")!='AGUARDANDO_PAGAMENTO':raise RuntimeError('OS não permaneceu aguardando pagamento')
        print('FALHAS:pagamento-recusado',flush=True)
    post(18080,'/v1/ordens/'+osid+'/pagamentos',{'resultadoSimulado':'approved'},operator,202)
    wait(lambda:sql('os',f"SELECT 1 FROM os_ordens WHERE id='{osid}' AND status='AGUARDANDO_RETIRADA'"),'Pagamento não retornou ao OS')
    print('BDD:pagamento',flush=True)
    if cenario=='entrega':
        caminho='http://127.0.0.1:18080/v1/ordens/'+osid+'/entrega'; operacao=str(uuid.uuid4())
        def entregar(chave):
            req=urllib.request.Request(caminho,data=b'',headers={'Authorization':'Bearer '+operator,'Idempotency-Key':chave},method='POST')
            try:
                with urllib.request.urlopen(req,timeout=8) as resposta:return resposta.status
            except urllib.error.HTTPError as erro:return erro.code
        if entregar(operacao)!=201 or entregar(operacao)!=200 or entregar(str(uuid.uuid4()))!=409:raise RuntimeError('Entrega ou idempotência inválida')
        if sql('os',f"SELECT status FROM os_ordens WHERE id='{osid}'")!='ENTREGUE':raise RuntimeError('OS não foi entregue')
        if sql('os',f"SELECT count(*) FROM os_entregas WHERE os_id='{osid}'")!='1':raise RuntimeError('Quantidade de entregas inválida')
        if sql('os',f"SELECT count(*) FROM os_outbox WHERE saga_id='{saga}' AND tipo='SolicitarNotificacao' AND payload->>'assunto'='Atualização da OS: ENTREGUE'")!='1':raise RuntimeError('Solicitação de notificação de entrega ausente')
        print('FASE6:entrega-idempotente',flush=True)
finally:
    for _,process in forwards:process.terminate()
    temporary.cleanup()
