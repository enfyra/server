import { describe, expect, it, vi } from 'vitest';
import { DynamicWebSocketGateway, WebsocketContextFactory } from '../../src/modules/websocket';

function createGateway(socket: any) {
  const namespace = {
    sockets: new Map(socket ? [[socket.id, socket]] : []),
  };
  const server = {
    of: vi.fn(() => namespace),
  };
  const gateway = Object.create(DynamicWebSocketGateway.prototype);
  gateway.server = server;
  return { gateway: gateway as DynamicWebSocketGateway, server };
}

describe('DynamicWebSocketGateway.broadcastToRoom', () => {
  it('emits to a room within the requested gateway namespace', () => {
    const gateway = Object.create(DynamicWebSocketGateway.prototype);
    gateway.emitToNamespaceRoom = vi.fn();

    gateway.emitToRoom('/chat', 'conversation:1', 'chat:message', {
      text: 'hello',
    });

    expect(gateway.emitToNamespaceRoom).toHaveBeenCalledWith(
      '/chat',
      'conversation:1',
      'chat:message',
      { text: 'hello' },
    );
  });

  it('broadcasts to a room through the sender socket so the sender is excluded', () => {
    const emit = vi.fn();
    const to = vi.fn(() => ({ emit }));
    const socket = { id: 'socket-1', to };
    const { gateway, server } = createGateway(socket);

    gateway.broadcastToRoom('/chat', 'socket-1', 'conversation:1', 'chat:message', {
      text: 'hello',
    });

    expect(server.of).toHaveBeenCalledWith('/chat');
    expect(to).toHaveBeenCalledWith('conversation:1');
    expect(emit).toHaveBeenCalledWith('chat:message', { text: 'hello' });
  });

  it('does nothing when the sender socket is no longer connected', () => {
    const { gateway } = createGateway(null);

    expect(() =>
      gateway.broadcastToRoom('/chat', 'missing', 'conversation:1', 'chat:message', {
        text: 'hello',
      }),
    ).not.toThrow();
  });

  it('exposes broadcastToRoom on bound script socket context', () => {
    const broadcastToRoom = vi.fn();
    const factory = new WebsocketContextFactory({
      dynamicWebSocketGateway: { broadcastToRoom } as any,
    });

    const socket = factory.createBoundProxy('/chat', 'socket-1');
    socket.broadcastToRoom?.('conversation:1', 'chat:message', { text: 'hello' });

    expect(broadcastToRoom).toHaveBeenCalledWith(
      '/chat',
      'socket-1',
      'conversation:1',
      'chat:message',
      { text: 'hello' },
    );
  });

  it('exposes emitToCurrentRoom on bound script socket context', () => {
    const emitToNamespaceRoom = vi.fn();
    const factory = new WebsocketContextFactory({
      dynamicWebSocketGateway: { emitToNamespaceRoom } as any,
    });

    const socket = factory.createBoundProxy('/chat', 'socket-1');
    socket.emitToCurrentRoom?.('conversation:1', 'chat:message', { text: 'hello' });

    expect(emitToNamespaceRoom).toHaveBeenCalledWith(
      '/chat',
      'conversation:1',
      'chat:message',
      { text: 'hello' },
    );
  });

  it('prefers allSockets over fetchSockets when counting namespace room size', async () => {
    const allSockets = vi.fn().mockResolvedValue(new Set(['s1', 's2', 's3']));
    const fetchSockets = vi.fn().mockResolvedValue([]);
    const gateway = Object.create(DynamicWebSocketGateway.prototype) as any;
    gateway.server = {
      of: vi.fn(() => ({
        in: vi.fn(() => ({ allSockets, fetchSockets })),
      })),
    };

    const count = await gateway.namespaceRoomSize('/chat', 'room-1');
    expect(count).toBe(3);
    expect(allSockets).toHaveBeenCalledOnce();
    expect(fetchSockets).not.toHaveBeenCalled();
  });

  it('encodes non-binary room broadcasts once per room instead of once per socket', async () => {
    const encode = vi.fn(() => ['42/chat,["chat:message",{"text":"hi"}]']);
    const sockets = new Map<string, any>();
    const writeToEngine = vi.fn();
    const notifyOutgoingListeners = vi.fn();
    for (let i = 0; i < 5; i++) {
      sockets.set(`s${i}`, {
        id: `s${i}`,
        emit: vi.fn(),
        notifyOutgoingListeners,
        client: { conn: { readyState: 'open' }, writeToEngine },
      });
    }
    const gateway = Object.create(DynamicWebSocketGateway.prototype) as any;
    gateway.roomFanoutChunkSize = 50;
    gateway.roomFanoutParallelChunks = 4;
    gateway.server = {
      of: vi.fn(() => ({
        name: '/chat',
        adapter: { rooms: new Map([['room-1', new Set(sockets.keys())]]) },
        server: { encoder: { encode }, opts: {} },
        sockets,
      })),
    };

    await gateway.emitLocalRoomInChunks({
      path: '/chat',
      room: 'room-1',
      event: 'chat:message',
      data: { text: 'hi' },
    });

    expect(encode).toHaveBeenCalledOnce();
    expect(writeToEngine).toHaveBeenCalledTimes(5);
    expect(writeToEngine).toHaveBeenCalledWith(
      ['42/chat,["chat:message",{"text":"hi"}]'],
      { preEncoded: true },
    );
    expect(notifyOutgoingListeners).toHaveBeenCalledTimes(5);
    for (const sock of sockets.values()) {
      expect(sock.emit).not.toHaveBeenCalled();
    }
  });

  it('falls back to socket.emit for binary room payloads or missing encoder', async () => {
    const encode = vi.fn(() => ['should-not-use']);
    const s1 = { id: 's1', emit: vi.fn(), client: { writeToEngine: vi.fn() } };
    const gateway = Object.create(DynamicWebSocketGateway.prototype) as any;
    gateway.roomFanoutChunkSize = 50;
    gateway.roomFanoutParallelChunks = 4;
    gateway.server = {
      of: vi.fn(() => ({
        name: '/chat',
        adapter: { rooms: new Map([['room-1', new Set(['s1'])]]) },
        server: { encoder: { encode }, opts: {} },
        sockets: new Map([['s1', s1]]),
      })),
    };

    await gateway.emitLocalRoomInChunks({
      path: '/chat',
      room: 'room-1',
      event: 'chat:file',
      data: { file: Buffer.from('abc') },
    });

    expect(encode).not.toHaveBeenCalled();
    expect(s1.client.writeToEngine).not.toHaveBeenCalled();
    expect(s1.emit).toHaveBeenCalledWith('chat:file', { file: Buffer.from('abc') });

    const gatewayNoEncoder = Object.create(DynamicWebSocketGateway.prototype) as any;
    const s2 = { id: 's2', emit: vi.fn() };
    gatewayNoEncoder.roomFanoutChunkSize = 50;
    gatewayNoEncoder.roomFanoutParallelChunks = 4;
    gatewayNoEncoder.server = {
      of: vi.fn(() => ({
        name: '/chat',
        adapter: { rooms: new Map([['room-1', new Set(['s2'])]]) },
        sockets: new Map([['s2', s2]]),
      })),
    };

    await gatewayNoEncoder.emitLocalRoomInChunks({
      path: '/chat',
      room: 'room-1',
      event: 'chat:msg',
      data: { ok: true },
    });

    expect(s2.emit).toHaveBeenCalledWith('chat:msg', { ok: true });
  });
});
