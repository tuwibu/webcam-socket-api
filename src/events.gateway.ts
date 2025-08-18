import {
  WebSocketGateway,
  WebSocketServer,
  SubscribeMessage,
  MessageBody,
  ConnectedSocket,
} from '@nestjs/websockets';
import { Server, Socket } from 'socket.io';
import * as fs from 'fs';
import * as path from 'path';
import { spawn } from 'child_process';

type RecState = {
  writeStream: fs.WriteStream;
  webmPath: string;
  mp4Path: string;
  mime?: string;
};

@WebSocketGateway({
  cors: { origin: '*'},
  maxHttpBufferSize: 1e8, // 100MB/chunk để an toàn
})
export class EventsGateway {
  @WebSocketServer()
  server: Server;

  // Mỗi client có một rec state khi đang ghi
  private recordings = new Map<string, RecState>();

  @SubscribeMessage('register')
  onRegister(@ConnectedSocket() client: Socket, @MessageBody() who: string) {
    console.log(`[register] ${client.id} -> ${who}`);
  }

  // ---- Signaling (tùy bạn giữ nguyên như bạn đang có) ----
  @SubscribeMessage('message')
  onSignaling(@ConnectedSocket() client: Socket, @MessageBody() msg: any) {
    // demo: phát lại cho tất cả (hoặc định tuyến theo room)
    client.broadcast.emit('message', msg);
  }

  // ---- Ghi video từ MediaRecorder ----
  @SubscribeMessage('video-start')
  onVideoStart(
    @ConnectedSocket() client: Socket,
    @MessageBody()
    body: {
      filename?: string; // không bắt buộc
      mime?: string;     // ví dụ "video/webm;codecs=vp8"
    },
  ) {
    const recDir = path.join(process.cwd(), 'recordings');
    if (!fs.existsSync(recDir)) fs.mkdirSync(recDir, { recursive: true });

    // đặt tên file
    const base = body?.filename?.replace(/[^\w.-]/g, '') || `${Date.now()}_${client.id}`;
    const webmPath = path.join(recDir, `${base}.webm`);
    const mp4Path = path.join(recDir, `${base}.mp4`);

    const writeStream = fs.createWriteStream(webmPath, { flags: 'a' });
    this.recordings.set(client.id, { writeStream, webmPath, mp4Path, mime: body?.mime });

    console.log(`[video-start] ${client.id} -> ${webmPath}`);
    client.emit('video-ack', { ok: true, step: 'start', webmPath });
  }

  // chunk là binary (ArrayBuffer) -> ở Node sẽ là Buffer
  @SubscribeMessage('video-chunk')
  onVideoChunk(@ConnectedSocket() client: Socket, @MessageBody() chunk: Buffer) {
    const rec = this.recordings.get(client.id);
    if (!rec) return;
    rec.writeStream.write(chunk);
  }

  @SubscribeMessage('video-end')
  async onVideoEnd(
    @ConnectedSocket() client: Socket,
    @MessageBody() body: { toMp4?: boolean } = { toMp4: true },
  ) {
    const rec = this.recordings.get(client.id);
    if (!rec) {
      client.emit('video-ack', { ok: false, step: 'end', reason: 'no-active-recording' });
      return;
    }

    // đóng stream trước khi convert
    await new Promise<void>((resolve) => rec.writeStream.end(resolve));
    this.recordings.delete(client.id);
    console.log(`[video-end] ${client.id} -> ${rec.webmPath}`);

    if (!body.toMp4) {
      client.emit('video-ack', { ok: true, step: 'end', webmPath: rec.webmPath });
      return;
    }

    // Convert sang MP4 bằng ffmpeg (yêu cầu máy chủ có ffmpeg)
    // Re-encode để tương thích rộng: h264 + aac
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

    const ff = spawn('ffmpeg', args, { stdio: 'inherit' });
    ff.on('close', (code) => {
      if (code === 0) {
        client.emit('video-ack', { ok: true, step: 'mp4', mp4Path: rec.mp4Path });
        console.log(`[ffmpeg] done -> ${rec.mp4Path}`);
      } else {
        client.emit('video-ack', { ok: false, step: 'mp4', code });
      }
    });
  }
}
