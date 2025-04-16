import { Module } from '@nestjs/common'

import { BetTickerController } from './bet-ticker.controller'
import { BetTickerService } from './bet-ticker.service'

@Module({
	controllers: [BetTickerController],
	providers: [BetTickerService],
})
export class BetTickerModule {}
