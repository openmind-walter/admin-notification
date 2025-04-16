import { Test, TestingModule } from '@nestjs/testing'

import { BetTickerController } from './bet-ticker.controller'
import { BetTickerService } from './bet-ticker.service'

describe('BetTickerController', () => {
	let controller: BetTickerController

	beforeEach(async () => {
		const module: TestingModule = await Test.createTestingModule({
			controllers: [BetTickerController],
			providers: [BetTickerService],
		}).compile()

		controller = module.get<BetTickerController>(BetTickerController)
	})

	it('should be defined', () => {
		expect(controller).toBeDefined()
	})
})
