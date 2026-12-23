import { ProvisionOutcome, ProvisionResult } from '../../provisioning';
import { NexoSession } from '../../session';
import {
  type StreamDefinition as ProtoStreamDefinition,
  ProvisionOutcome as ProtoProvisionOutcome,
} from '../../wire/wire_codec';
import { ProtocolError } from '../../errors';
import { StreamCreateOptions, StreamDefinition } from './types';

function readStreamDefinition(def: ProtoStreamDefinition): StreamDefinition {
  return {
    name: def.name,
    config: {
      retention: {
        maxAgeMs: def.retentionMaxAgeMs !== undefined ? Number(def.retentionMaxAgeMs) : null,
        maxBytes: def.retentionMaxBytes !== undefined ? Number(def.retentionMaxBytes) : null,
      },
      maxAckPending: Number(def.maxAckPending),
      maxAckPendingBytes: Number(def.maxAckPendingBytes),
      ackWaitMs: Number(def.ackWaitMs),
      maxDeliveries: def.maxDeliveries,
    },
  };
}

function readProvisionOutcome(outcome: ProtoProvisionOutcome): ProvisionOutcome {
  if (outcome === ProtoProvisionOutcome.CREATED) return 'created';
  if (outcome === ProtoProvisionOutcome.UNCHANGED) return 'unchanged';
  throw new ProtocolError(`Unknown stream provision outcome: ${outcome}`);
}

export const StreamCommands = {
  create: async (session: NexoSession, name: string, options: StreamCreateOptions): Promise<ProvisionResult<StreamDefinition>> => {
    const res = await session.invoke(o => session.clients.stream.createStream({
      stream: name,
      retentionMaxAgeMs: options.retention?.maxAgeMs !== undefined ? BigInt(options.retention.maxAgeMs) : undefined,
      retentionMaxBytes: options.retention?.maxBytes !== undefined ? BigInt(options.retention.maxBytes) : undefined,
    }, o));
    return {
      status: readProvisionOutcome(res.outcome),
      definition: readStreamDefinition(res.definition!),
    };
  },

  describe: async (session: NexoSession, name: string): Promise<StreamDefinition> => {
    const res = await session.invoke(o => session.clients.stream.describeStream({ stream: name }, o));
    return readStreamDefinition(res.definition!);
  },

  exists: async (session: NexoSession, name: string): Promise<boolean> => {
    const res = await session.invoke(o => session.clients.stream.streamExists({ stream: name }, o));
    return res.exists;
  },

  delete: (session: NexoSession, name: string) =>
    session.invoke(o => session.clients.stream.deleteStream({ stream: name }, o)),
};
