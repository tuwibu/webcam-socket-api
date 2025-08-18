import {
  WebSocketGateway,
  WebSocketServer,
  SubscribeMessage,
  MessageBody,
  ConnectedSocket,
  OnGatewayInit,
  OnGatewayConnection,
  OnGatewayDisconnect,
} from '@nestjs/websockets';
import { Server, Socket } from 'socket.io';
import * as fs from 'fs';
import * as path from 'path';
import { spawn } from 'child_process';
import { Logger } from '@nestjs/common';

type RecState = {
  writeStream: fs.WriteStream;
  webmPath: string;
  mp4Path: string;
  mime?: string;
  startedAt: number;
  chunks: number;
  bytes: number;
  seq: number; // số thứ tự chunk để client phát theo đúng thứ tự
};

@WebSocketGateway({
  cors: { origin: '*' },
  maxHttpBufferSize: 1e8, // 100MB/chunk cho an toàn (tùy chỉnh theo nhu cầu)
})
export class EventsGateway
  implements OnGatewayInit, OnGatewayConnection, OnGatewayDisconnect
{
  @WebSocketServer()
  server: Server;

  private readonly logger = new Logger(EventsGateway.name);

  // Trạng thái ghi của từng client
  private recordings = new Map<string, RecState>();

  // ====== Lifecycle ======
  afterInit(server: Server) {
    this.logger.log('Gateway initialized');
  }

  handleConnection(client: Socket) {
    const ip =
      (client.handshake.headers['x-forwarded-for'] as string)?.split(',')[0]?.trim() ||
      client.handshake.address;
    this.logger.log(`Client connected: ${client.id} from ${ip}`);
    client.emit('server_welcome', { msg: 'Connected to NestJS Socket.IO' });
  }

  handleDisconnect(client: Socket) {
    this.logger.warn(`Client disconnected: ${client.id}`);

    // Nếu còn file mở, đóng lại
    const rec = this.recordings.get(client.id);
    if (rec) {
      try {
        rec.writeStream.end();
      } catch {}
      this.recordings.delete(client.id);
      this.logger.warn(`Recording state cleaned for ${client.id} (disconnect)`);

      // Phát tín hiệu "end" cho các client khác biết stream này dừng đột ngột
      client.broadcast.emit('streaming', {
        type: 'end',
        clientId: client.id,
        reason: 'disconnect',
        webmPath: rec.webmPath,
        mp4Path: null,
      });
    }
  }

  // ====== Tuỳ chọn event khác (không cần rooms) ======
  @SubscribeMessage('register')
  onRegister(@ConnectedSocket() client: Socket, @MessageBody() who: string) {
    this.logger.log(`[register] ${client.id} -> ${who}`);
  }

  // ====== Ghi video + Broadcast qua kênh 'streaming' ======

  @SubscribeMessage('video-start')
  onVideoStart(
    @ConnectedSocket() client: Socket,
    @MessageBody()
    body: {
      filename?: string; // optional
      mime?: string;     // ví dụ "video/webm;codecs=vp8"
    },
  ) {
    const recDir = path.join(process.cwd(), 'recordings');
    if (!fs.existsSync(recDir)) fs.mkdirSync(recDir, { recursive: true });

    const safeBase =
      body?.filename?.replace(/[^\w.-]/g, '') || `${Date.now()}_${client.id}`;
    const webmPath = path.join(recDir, `${safeBase}.webm`);
    const mp4Path = path.join(recDir, `${safeBase}.mp4`);

    const writeStream = fs.createWriteStream(webmPath, { flags: 'a' });

    writeStream.on('open', () => {
      this.logger.log(
        `[video-start] ${client.id} opened ${path.basename(webmPath)} (mime=${body?.mime ?? 'n/a'})`,
      );
    });
    writeStream.on('error', (err) => {
      this.logger.error(`[video] stream error for ${client.id}: ${err?.message}`, err?.stack);
      client.emit('video-ack', { ok: false, step: 'start', error: 'write-stream-error' });
    });
    writeStream.on('close', () => {
      this.logger.log(`[video] write stream closed for ${client.id}`);
    });

    this.recordings.set(client.id, {
      writeStream,
      webmPath,
      mp4Path,
      mime: body?.mime,
      startedAt: Date.now(),
      chunks: 0,
      bytes: 0,
      seq: 0,
    });

    // Trả ACK riêng cho client gửi
    client.emit('video-ack', { ok: true, step: 'start', webmPath });

    // **Broadcast** cho TẤT CẢ socket KHÁC biết stream này bắt đầu
    client.broadcast.emit('streaming', {
      type: 'start',
      clientId: client.id,
      filename: path.basename(webmPath),
      mime: body?.mime || 'video/webm',
      ts: Date.now(),
    });
  }

  // chunk là binary Buffer (Socket.IO hỗ trợ binary)
  @SubscribeMessage('video-chunk')
  onVideoChunk(
    @ConnectedSocket() client: Socket,
    @MessageBody() chunk: Buffer,
  ) {
    const rec = this.recordings.get(client.id);
    if (!rec) {
      this.logger.warn(`[video-chunk] ${client.id} has no active recording`);
      client.emit('video-ack', { ok: false, step: 'chunk', error: 'no-active-recording' });
      return;
    }

    rec.writeStream.write(chunk);
    rec.chunks += 1;
    rec.bytes += chunk.length;
    rec.seq += 1;

    // **Broadcast chunk** ra kênh 'streaming' (ngoại trừ người gửi)
    client.broadcast.emit('streaming', {
      type: 'chunk',
      clientId: client.id,
      seq: rec.seq,        // giúp client phát đúng thứ tự
      size: chunk.length,  // thông tin phụ
      data: chunk,         // BINARY ~ chính là dữ liệu video
    });

    // Log định kỳ để tránh spam
    if (rec.chunks % 30 === 0) {
      const sec = Math.max(1, (Date.now() - rec.startedAt) / 1000);
      const mb = (rec.bytes / (1024 * 1024)).toFixed(2);
      const mbps = (((rec.bytes * 8) / 1_000_000) / sec).toFixed(2);
      this.logger.log(
        `[video-chunk] ${client.id} chunks=${rec.chunks} total=${mb}MB avg=${mbps}Mbps`,
      );
    }
  }

  @SubscribeMessage('video-end')
  async onVideoEnd(
    @ConnectedSocket() client: Socket,
    @MessageBody() body: { toMp4?: boolean } = { toMp4: true },
  ) {
    const rec = this.recordings.get(client.id);
    if (!rec) {
      this.logger.warn(`[video-end] ${client.id} has no active recording`);
      client.emit('video-ack', { ok: false, step: 'end', reason: 'no-active-recording' });
      return;
    }

    // đóng stream trước khi convert
    await new Promise<void>((resolve) => rec.writeStream.end(resolve));
    this.recordings.delete(client.id);

    const durSec = Math.max(1, (Date.now() - rec.startedAt) / 1000);
    const sizeMb = (rec.bytes / (1024 * 1024)).toFixed(2);
    const avgMbps = (((rec.bytes * 8) / 1_000_000) / durSec).toFixed(2);

    this.logger.log(
      `[video-end] ${client.id} -> ${rec.webmPath} size=${sizeMb}MB duration=${durSec.toFixed(
        1,
      )}s avg=${avgMbps}Mbps chunks=${rec.chunks}`,
    );

    // **Broadcast** cho TẤT CẢ socket KHÁC biết stream đã kết thúc (webm có sẵn)
    client.broadcast.emit('streaming', {
      type: 'end',
      clientId: client.id,
      webmPath: rec.webmPath,
      mp4Path: null, // sẽ gửi thêm sự kiện 'mp4' sau nếu convert
    });

    if (!body.toMp4) {
      client.emit('video-ack', { ok: true, step: 'end', webmPath: rec.webmPath });
      return;
    }

    // Convert sang MP4 bằng ffmpeg
    const args = [
      '-y',
      '-fflags', '+genpts',
      '-i', rec.webmPath,
      '-c:v', 'libx264',
      '-preset', 'veryfast',
      '-crf', '23',
      '-pix_fmt', 'yuv420p',
      '-c:a', 'aac',
      '-movflags', '+faststart',
      rec.mp4Path,
    ];

    this.logger.log(`[ffmpeg] start: ${args.join(' ')}`);
    const ff = spawn('ffmpeg', args);

    ff.stdout.on('data', (d) => this.logger.debug(`[ffmpeg][stdout] ${d.toString()}`));
    ff.stderr.on('data', (d) => this.logger.debug(`[ffmpeg][stderr] ${d.toString()}`));

    ff.on('error', (err) => {
      this.logger.error(`[ffmpeg] spawn error: ${err?.message}`, err?.stack);
    });

    ff.on('close', (code) => {
      if (code === 0) {
        this.logger.log(`[ffmpeg] done -> ${rec.mp4Path}`);
        // ACK riêng cho client gửi
        client.emit('video-ack', { ok: true, step: 'mp4', mp4Path: rec.mp4Path });
        // **Broadcast** thông báo MP4 đã sẵn sàng cho TẤT CẢ socket KHÁC
        client.broadcast.emit('streaming', {
          type: 'mp4',
          clientId: client.id,
          mp4Path: rec.mp4Path,
        });
      } else {
        this.logger.error(`[ffmpeg] exit code ${code}`);
        client.emit('video-ack', { ok: false, step: 'mp4', code });
      }
    });
  }
}
