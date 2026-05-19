import { Injectable, OnModuleInit, OnModuleDestroy, Logger } from '@nestjs/common';
import { Kafka, Consumer, logLevel } from 'kafkajs';

@Injectable()
export class KafkaService implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(KafkaService.name);

  private kafka = new Kafka({
    clientId: 'salas-cx-app',
    brokers: ['localhost:9092'],
    logLevel: logLevel.ERROR,
  });

  private consumer: Consumer = this.kafka.consumer({
    groupId: 'salas-cx-group-v3',
  });

  async onModuleInit() {
    try {
      await this.consumer.connect();
      this.logger.log('✅ Consumer conectado a Kafka');

      await this.consumer.subscribe({
        topic: 'salas_cx_db.public.pacientes',
        fromBeginning: false,
      });

      await this.consumer.run({
        eachMessage: async ({ message }) => {
          const raw = message.value?.toString();
          if (!raw) return;

          try {
            const evento = JSON.parse(raw);

            // Con add.fields: "op,ts_ms" el campo llega como __op
            const operacion = evento.__op ?? evento.op ?? 'desconocida';

            const ops: Record<string, string> = {
              c: '🟢 INSERT — nuevo paciente',
              u: '🟡 UPDATE — paciente actualizado',
              d: '🔴 DELETE — paciente eliminado',
              r: '🔵 SNAPSHOT — lectura inicial',
            };

            this.logger.log('━━━━━━━━━━━━━━━━━━━━━━━━━━━━');
            this.logger.log(`Operación : ${ops[operacion] ?? operacion}`);
            this.logger.log(`ID        : ${evento.id_paciente ?? '—'}`);
            this.logger.log(`Estado    : ${evento.estado ?? '—'}`);
            this.logger.log(`Hora      : ${new Date().toLocaleTimeString()}`);
            this.logger.log('━━━━━━━━━━━━━━━━━━━━━━━━━━━━');

          } catch {
            this.logger.warn('Mensaje no parseable: ' + raw);
          }
        },
      });
    } catch (error) {
      this.logger.error('❌ Error conectando a Kafka: ' + error.message);
    }
  }

  async onModuleDestroy() {
    await this.consumer.disconnect();
  }
}