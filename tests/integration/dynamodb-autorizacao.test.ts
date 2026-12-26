import { InvalidEventError } from '../../src/application/ports/EventSchemaValidator';
import { CreateTableCommand, DeleteTableCommand, DescribeTableCommand } from '@aws-sdk/client-dynamodb';
import { PutCommand, GetCommand, ScanCommand } from '@aws-sdk/lib-dynamodb';
import { DynamoDBStreamsClient } from '@aws-sdk/client-dynamodb-streams';
import { DynamoDBClient } from '@aws-sdk/client-dynamodb';
import { createDynamoDbClient } from '../../src/adapters/outbound/dynamodb/DynamoDbClientFactory';
import { DynamoDbLimitRepository } from '../../src/adapters/outbound/dynamodb/DynamoDbLimitRepository';
import { DynamoDbIdempotencyRepository } from '../../src/adapters/outbound/dynamodb/DynamoDbIdempotencyRepository';
import {
  buildContractItem,
  parseOutboxEventItem,
  ENTITY_OUTBOX,
  ENTITY_ATTRIBUTE,
  contractKey,
} from '../../src/adapters/outbound/dynamodb/DynamoDbTable';
import { Contrato } from '../../src/domain/entities/Contrato';
import { AutorizarTransacaoUseCase } from '../../src/application/use-cases/AutorizarTransacaoUseCase';
import type { AutorizarTransacaoCommand } from '../../src/application/use-cases/AutorizarTransacaoUseCase';
import { InMemoryCircuitBreaker } from '../../src/adapters/outbound/circuit-breaker/InMemoryCircuitBreaker';
import { JsonSchemaEventValidator } from '../../src/adapters/outbound/validation/JsonSchemaEventValidator';
import { SystemClock } from '../../src/adapters/outbound/clock/SystemClock';
import { UuidIdGenerator } from '../../src/adapters/outbound/id/UuidIdGenerator';
import { OutboxRelay } from '../../src/relay/OutboxRelay';
import { InMemoryCheckpointStore } from '../../src/relay/CheckpointStore';
import { InMemoryDomainEventPublisher } from '../../src/adapters/outbound/inmemory';
import type { Logger } from '../../src/application/ports/Logger';
import { IdempotencyConflictError } from '../../src/domain/errors/DomainError';

const endpoint = process.env.DYNAMODB_ENDPOINT ?? 'http://localhost:8000';
const region = process.env.AWS_REGION ?? 'us-east-1';
const TABLE = `auth-it-${Date.now()}`;
const CHECKPOINT_TABLE = `${TABLE}-checkpoint`;

const silentLogger: Logger = {
  info: () => undefined,
  warn: () => undefined,
  error: () => undefined,
};

const raw = new DynamoDBClient({
  region,
  endpoint,
  credentials: { accessKeyId: 'local', secretAccessKey: 'local' },
});
const doc = createDynamoDbClient({
  region,
  endpoint,
  accessKeyId: 'local',
  secretAccessKey: 'local',
});
const streams = new DynamoDBStreamsClient({
  region,
  endpoint,
  credentials: { accessKeyId: 'local', secretAccessKey: 'local' },
});

async function waitActive(name: string): Promise<void> {
  for (let i = 0; i < 40; i += 1) {
    const d = await raw.send(new DescribeTableCommand({ TableName: name }));
    if (d.Table?.TableStatus === 'ACTIVE') return;
    await new Promise((r) => setTimeout(r, 250));
  }
  throw new Error(`Tabela ${name} não ficou ACTIVE`);
}

async function ensureTables(): Promise<void> {
  await raw.send(
    new CreateTableCommand({
      TableName: TABLE,
      BillingMode: 'PAY_PER_REQUEST',
      AttributeDefinitions: [
        { AttributeName: 'PK', AttributeType: 'S' },
        { AttributeName: 'SK', AttributeType: 'S' },
        { AttributeName: 'gsi1_pk', AttributeType: 'S' },
        { AttributeName: 'gsi1_sk', AttributeType: 'S' },
      ],
      KeySchema: [
        { AttributeName: 'PK', KeyType: 'HASH' },
        { AttributeName: 'SK', KeyType: 'RANGE' },
      ],
      GlobalSecondaryIndexes: [
        {
          IndexName: 'gsi-auth',
          KeySchema: [
            { AttributeName: 'gsi1_pk', KeyType: 'HASH' },
            { AttributeName: 'gsi1_sk', KeyType: 'RANGE' },
          ],
          Projection: { ProjectionType: 'ALL' },
        },
      ],
      StreamSpecification: { StreamEnabled: true, StreamViewType: 'NEW_IMAGE' },
    }),
  );
  await raw.send(
    new CreateTableCommand({
      TableName: CHECKPOINT_TABLE,
      BillingMode: 'PAY_PER_REQUEST',
      AttributeDefinitions: [
        { AttributeName: 'PK', AttributeType: 'S' },
        { AttributeName: 'SK', AttributeType: 'S' },
      ],
      KeySchema: [
        { AttributeName: 'PK', KeyType: 'HASH' },
        { AttributeName: 'SK', KeyType: 'RANGE' },
      ],
    }),
  );
  await waitActive(TABLE);
  await waitActive(CHECKPOINT_TABLE);
}

async function dropTables(): Promise<void> {
  for (const name of [TABLE, CHECKPOINT_TABLE]) {
    try {
      await raw.send(new DeleteTableCommand({ TableName: name }));
    } catch {
      // ignore
    }
  }
}

async function seedContrato(id: string, available: number): Promise<void> {
  const contrato = Contrato.create({
    idContrato: id,
    availableLimit: available,
    totalLimit: available,
    moeda: 'BRL',
    ativo: true,
  });
  await doc.send(
    new PutCommand({
      TableName: TABLE,
      Item: buildContractItem(contrato),
    }),
  );
}

function buildUseCase(): AutorizarTransacaoUseCase {
  return new AutorizarTransacaoUseCase(
    new DynamoDbLimitRepository(doc, TABLE, silentLogger),
    new DynamoDbIdempotencyRepository(doc, TABLE),
    new JsonSchemaEventValidator(),
    silentLogger,
    new SystemClock(),
    new UuidIdGenerator(),
    new InMemoryCircuitBreaker({ forceOpen: false, failureThreshold: 5, cooldownMs: 30_000 }),
    { idempotencyTtlSeconds: 86400 },
  );
}

function cmd(partial: Partial<AutorizarTransacaoCommand> & { idContrato: string }): AutorizarTransacaoCommand {
  return {
    idConta: 'ACC-IT',
    valor: 100,
    moeda: 'BRL',
    tipoOperacao: 'DEBITO',
    idempotencyKey: `key-${Math.random().toString(36).slice(2)}`,
    correlationId: 'corr-it',
    traceId: null,
    ...partial,
  };
}

describe('Integração DynamoDB Local', () => {
  beforeAll(async () => {
    await ensureTables();
  }, 60_000);

  afterAll(async () => {
    await dropTables();
    streams.destroy();
    doc.destroy();
    raw.destroy();
  }, 30_000);

  it('aprova, grava outbox na mesma transação e relay preserva event_id', async () => {
    const idContrato = 'CTR-OUTBOX';
    await seedContrato(idContrato, 1000);
    const useCase = buildUseCase();
    const result = await useCase.execute(
      cmd({ idContrato, valor: 150, idempotencyKey: 'outbox-key-1' }),
    );
    expect(result.kind).toBe('APROVADA');

    const outboxScan = await doc.send(
      new ScanCommand({
        TableName: TABLE,
        FilterExpression: '#e = :outbox',
        ExpressionAttributeNames: { '#e': ENTITY_ATTRIBUTE },
        ExpressionAttributeValues: { ':outbox': ENTITY_OUTBOX },
      }),
    );
    const outboxItems = (outboxScan.Items ?? []).filter(
      (i) => i.id_contrato === idContrato,
    );
    expect(outboxItems).toHaveLength(1);
    const eventId = String(outboxItems[0]!.event_id);

    const publisher = new InMemoryDomainEventPublisher();
    const relay = new OutboxRelay({
      streams,
      dynamo: raw,
      tableName: TABLE,
      publisher,
      checkpoint: new InMemoryCheckpointStore(),
      logger: silentLogger,
      pollIntervalMs: 50,
      batchSize: 100,
      sleep: async () => undefined,
    });

    // DynamoDB Local streams podem precisar de alguns polls
    let published = 0;
    for (let i = 0; i < 30 && published === 0; i += 1) {
      published += await relay.pollOnce();
      if (published === 0) await new Promise((r) => setTimeout(r, 200));
    }
    expect(published).toBeGreaterThanOrEqual(1);
    const match = publisher.published.find((e) => e.eventId === eventId);
    expect(match).toBeDefined();
    expect(match!.eventId).toBe(eventId);
  }, 90_000);

  it('replay idempotente → REPLAY sem nova reserva', async () => {
    const idContrato = 'CTR-REPLAY';
    await seedContrato(idContrato, 1000);
    const useCase = buildUseCase();
    const key = 'replay-key-1';
    const first = await useCase.execute(cmd({ idContrato, valor: 100, idempotencyKey: key }));
    expect(first.kind).toBe('APROVADA');
    const second = await useCase.execute(cmd({ idContrato, valor: 100, idempotencyKey: key }));
    expect(second.kind).toBe('REPLAY');
    const got = await doc.send(
      new GetCommand({ TableName: TABLE, Key: contractKey(idContrato), ConsistentRead: true }),
    );
    expect(got.Item!.available_limit).toBe(900);
  }, 60_000);

  it('mesma chave / payload diferente → 409', async () => {
    const idContrato = 'CTR-CONFLICT';
    await seedContrato(idContrato, 1000);
    const useCase = buildUseCase();
    const key = 'conflict-key-1';
    await useCase.execute(cmd({ idContrato, valor: 100, idempotencyKey: key }));
    await expect(
      useCase.execute(cmd({ idContrato, valor: 200, idempotencyKey: key })),
    ).rejects.toBeInstanceOf(IdempotencyConflictError);
  }, 60_000);

  it('concorrência: available=1000 + 2×700 → exatamente 1 aprovada (loop 10×)', async () => {
    for (let round = 0; round < 10; round += 1) {
      const idContrato = `CTR-CONC-${round}`;
      await seedContrato(idContrato, 1000);
      const useCase = buildUseCase();

      const [a, b] = await Promise.all([
        useCase.execute(
          cmd({ idContrato, valor: 700, idempotencyKey: `conc-${round}-a` }),
        ),
        useCase.execute(
          cmd({ idContrato, valor: 700, idempotencyKey: `conc-${round}-b` }),
        ),
      ]);

      const kinds = [a.kind, b.kind].sort();
      const aprovadas = [a, b].filter((r) => r.kind === 'APROVADA');
      const recusas = [a, b].filter(
        (r) => r.kind === 'LIMITE_INSUFICIENTE' || r.kind === 'CONFLITO',
      );

      expect(aprovadas).toHaveLength(1);
      expect(recusas).toHaveLength(1);
      expect(kinds.filter((k) => k === 'APROVADA')).toHaveLength(1);

      const got = await doc.send(
        new GetCommand({ TableName: TABLE, Key: contractKey(idContrato), ConsistentRead: true }),
      );
      expect(got.Item!.available_limit).toBe(300);
    }
  }, 180_000);

  it.each([
    { idContrato: ' ' }, { idConta: ' ' }, { moeda: 'BR' }, { valor: 0 },
    { tipoOperacao: 'OUTRA' }, { idempotencyKey: ' ' },
  ])('rejeita comando inválido antes da persistência %j', async (invalid) => {
    const command = cmd({ idContrato: 'INVALID', ...invalid });
    await expect(buildUseCase().execute(command)).rejects.toMatchObject({ code: 'COMANDO_INVALIDO' });
    const pk = 'IDEMPOTENCY#' + command.idempotencyKey;
    const result = await doc.send(new GetCommand({ TableName: TABLE, Key: { PK: pk, SK: pk } }));
    expect(result.Item).toBeUndefined();
  });

  it('preserva o limite e não emite evento quando o contrato está inativo', async () => {
    const idContrato = 'CTR-INATIVO';
    const item = buildContractItem(Contrato.create({
      idContrato, availableLimit: 300, totalLimit: 300, moeda: 'BRL', ativo: false,
    }));
    await doc.send(new PutCommand({ TableName: TABLE, Item: item }));
    await expect(buildUseCase().execute(cmd({ idContrato }))).resolves.toMatchObject({ kind: 'CONFLITO' });
    const all = await doc.send(new ScanCommand({ TableName: TABLE, ConsistentRead: true }));
    expect(all.Items?.filter((x) => x.id_contrato === idContrato)).toEqual([item]);
  });

  it.each(['DEBITO', 'RESERVA', 'CREDITO', 'ESTORNO'])('contrato ausente para %s', async (tipoOperacao) => {
    await expect(buildUseCase().execute(cmd({ idContrato: 'CTR-AUSENTE', tipoOperacao })))
      .rejects.toMatchObject({ code: 'CONTRATO_INEXISTENTE' });
  });

  it('persiste a recusa e não reaplica o débito', async () => {
    const idContrato = 'CTR-ZERO';
    await seedContrato(idContrato, 0);
    const u = buildUseCase();
    const request = cmd({ idContrato, tipoOperacao: 'RESERVA' });
    await expect(u.execute(request)).resolves.toMatchObject({ kind: 'LIMITE_INSUFICIENTE' });
    await expect(u.execute(request)).resolves.toMatchObject({ kind: 'REPLAY', autorizacao: { status: 'RECUSADA' } });
  });

  it('reconhece replay da reserva com metadados reordenados e preserva a correlação', async () => {
    const idContrato = 'CTR-META';
    await seedContrato(idContrato, 200);
    const u = buildUseCase();
    const request = cmd({ idContrato, tipoOperacao: 'RESERVA', idEstabelecimento: 'LOJA',
      metadata: { a: [1, 2], b: 'teste' }, traceId: 'test-trace' });
    const result = await u.execute(request);
    expect(result.kind).toBe('APROVADA');
    const replay = await u.execute({ ...request, metadata: { b: 'teste', a: [1, 2] } });
    expect(replay.kind).toBe('REPLAY');
    const all = await doc.send(new ScanCommand({ TableName: TABLE, ConsistentRead: true }));
    const events = all.Items?.filter((x) => x.entity === ENTITY_OUTBOX && x.id_contrato === idContrato);
    expect(events).toHaveLength(1);
    expect(events?.[0]).toMatchObject({ trace_id: 'test-trace', saldo_reservado: 100 });
  });

  it('abre o circuito após falhas consecutivas de leitura de contrato ausente', async () => {
    const u = buildUseCase();
    for (let i = 0; i < 5; i++) {
      await expect(u.execute(cmd({ idContrato: 'CTR-NONE' }))).rejects.toMatchObject({ code: 'CONTRATO_INEXISTENTE' });
    }
    await expect(u.execute(cmd({ idContrato: 'CTR-NONE' }))).resolves.toEqual({ kind: 'CIRCUITO_ABERTO' });
  });

  it('retorna conflito e não altera saldo em cancelamento transacional', async () => {
    const idContrato = 'CTR-CANCEL';
    await seedContrato(idContrato, 500);
    const u = buildUseCase();
    const original = doc.send.bind(doc);
    const spy = jest.spyOn(doc, 'send').mockImplementation(async (command) => {
      if (command.constructor.name === 'TransactWriteCommand') {
        throw Object.assign(new Error('conflict'), { name: 'TransactionConflictException' });
      }
      return original(command);
    });
    try {
      await expect(u.execute(cmd({ idContrato }))).resolves.toMatchObject({ kind: 'CONFLITO' });
    } finally {
      spy.mockRestore();
    }
    const state = await doc.send(new GetCommand({ TableName: TABLE, Key: contractKey(idContrato) }));
    expect(state.Item?.available_limit).toBe(500);
  });

  it('detecta registro incompleto da outbox antes da republicação', async () => {
    const key = { PK: 'OUTBOX#incomplete', SK: 'OUTBOX#incomplete' };
    await doc.send(new PutCommand({ TableName: TABLE, Item: {
      ...key, entity: ENTITY_OUTBOX, occurred_at: '2026-01-01T00:00:00.000Z',
    } }));
    const row = await doc.send(new GetCommand({ TableName: TABLE, Key: key, ConsistentRead: true }));
    const event = parseOutboxEventItem(row.Item!);
    expect(event).not.toBeNull();
    expect(() => new JsonSchemaEventValidator().assertValid(event!.toJson())).toThrow(InvalidEventError);
  });

  it.each([{ available_limit: -1 }, { total_limit: -1 }, { moeda: 'XX' }, { id_contrato: ' ' }])(
    'rejeita perfil inconsistente lido da tabela %j', async (bad) => {
      const idContrato = 'CTR-BAD';
      const item = buildContractItem(Contrato.create({
        idContrato, availableLimit: 100, totalLimit: 200, moeda: 'BRL', ativo: true,
      }));
      await doc.send(new PutCommand({ TableName: TABLE, Item: { ...item, ...bad } }));
      await expect(new DynamoDbLimitRepository(doc, TABLE, silentLogger).findById(idContrato))
        .rejects.toThrow(/deve ser|moeda deve ter 3 caracteres|obrigatório/);
    },
  );
});
