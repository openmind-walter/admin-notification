import { createKeyv } from '@keyv/redis'
import { CacheModule } from '@nestjs/cache-manager'
import { Logger, MiddlewareConsumer, Module, NestModule, RequestMethod } from '@nestjs/common'
import { ConfigModule, ConfigService } from '@nestjs/config'
import { APP_FILTER, APP_GUARD } from '@nestjs/core'
import { ThrottlerGuard, ThrottlerModule } from '@nestjs/throttler'

import AppController from './app.controller'
import AppService from './app.service'
import { BetTickerModule } from './bet-ticker/bet-ticker.module'
import GlobalExceptionFilter from './shared/filters/global-exception.filter'
import { AuthMiddleware } from './shared/middlewares/forward.middleware'

@Module({
	imports: [
		CacheModule.registerAsync({
			isGlobal: true,
			imports: [ConfigModule],
			inject: [ConfigService],
			useFactory: (config: ConfigService) => {
				return {
					stores: [createKeyv(config.get<string>('REDIS_URL'))],
				}
			},
		}),
		ConfigModule.forRoot({ isGlobal: true, expandVariables: true }),
		ThrottlerModule.forRootAsync({
			imports: [ConfigModule],
			inject: [ConfigService],
			useFactory: (config: ConfigService) => [
				{
					ttl: config.get<number>('THROTTLER_TTL'), // The number of milliseconds that each request will last in storage
					limit: config.get<number>('THROTTLER_LIMIT'), // The maximum number of requests within the TTL limit
				},
			],
		}),
		BetTickerModule,
	],
	controllers: [AppController],
	providers: [
		AppService,
		Logger,
		{
			provide: APP_GUARD,
			useClass: ThrottlerGuard,
		},
		{ provide: APP_FILTER, useClass: GlobalExceptionFilter }, // This will format and return structured error message when exception happens
	],
})
export default class AppModule implements NestModule {
	configure(consumer: MiddlewareConsumer) {
		consumer.apply(AuthMiddleware).forRoutes({ path: '*path', method: RequestMethod.ALL })
	}
}
