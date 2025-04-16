import { Test, TestingModule } from '@nestjs/testing'

import { BetTickerService } from './bet-ticker.service'

describe('BetTickerService', () => {
	let service: BetTickerService

	beforeEach(async () => {
		const module: TestingModule = await Test.createTestingModule({
			providers: [BetTickerService],
		}).compile()

		service = module.get<BetTickerService>(BetTickerService)
	})

	it('should be defined', () => {
		expect(service).toBeDefined()
	})
})
