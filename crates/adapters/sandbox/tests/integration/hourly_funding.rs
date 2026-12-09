// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

use std::{cell::RefCell, rc::Rc};

use nautilus_common::{
    cache::Cache,
    clients::ExecutionClient,
    clock::{Clock, TestClock},
    messages::{ExecutionEvent, execution::SubmitOrder},
    msgbus::{self, MessageBus},
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_execution::{
    client::core::ExecutionClientCore,
    engine::ExecutionEngine,
    funding::{FundingCheckpoint, MissedFundingReason},
};
use nautilus_live::runner::AsyncRunner;
use nautilus_model::{
    accounts::Account,
    data::{FundingRateUpdate, IndexPriceUpdate, MarkPriceUpdate, QuoteTick},
    enums::{AccountType, BookType, OmsType, OrderSide, OrderType, TimeInForce},
    identifiers::{AccountId, ClientId, InstrumentId, Symbol, TraderId, Venue},
    instruments::{Instrument, InstrumentAny, stubs::crypto_perpetual_ethusdt},
    orders::OrderTestBuilder,
    types::{Currency, Money, Price, Quantity},
};
use nautilus_portfolio::portfolio::Portfolio;
use nautilus_sandbox::{SandboxExecutionClient, SandboxExecutionClientConfig};
use rust_decimal::Decimal;

const SECOND: u64 = 1_000_000_000;
const HOUR: u64 = 3_600 * SECOND;

fn hyperliquid_perpetual(symbol: &str) -> InstrumentAny {
    let mut perpetual = crypto_perpetual_ethusdt();
    perpetual.id = InstrumentId::from(format!("{symbol}-USD-PERP.HYPERLIQUID").as_str());
    perpetual.raw_symbol = Symbol::from(symbol);
    perpetual.taker_fee = Decimal::new(5, 4);
    perpetual.maker_fee = Decimal::new(2, 4);
    perpetual.margin_init = Decimal::new(1, 1);
    perpetual.margin_maint = Decimal::new(1, 1);
    InstrumentAny::CryptoPerpetual(perpetual)
}

fn account_id() -> AccountId {
    AccountId::from("HYPERLIQUID-001")
}

fn hourly_client(
    clock: Rc<RefCell<TestClock>>,
    cache: Rc<RefCell<Cache>>,
) -> SandboxExecutionClient {
    let config = SandboxExecutionClientConfig::builder()
        .account_id(account_id())
        .venue(Venue::from("HYPERLIQUID"))
        .starting_balances(vec![Money::from("10000 USDT")])
        .base_currency(Currency::USDT())
        .account_type(AccountType::Margin)
        .oms_type(OmsType::Netting)
        .book_type(BookType::L1_MBP)
        .bar_execution(false)
        .trade_execution(false)
        .build();
    let core = ExecutionClientCore::new(
        TraderId::from("TESTER-001"),
        ClientId::from("SANDBOX"),
        config.venue,
        config.oms_type,
        config.account_id,
        config.account_type,
        config.base_currency,
        cache.clone(),
    );
    SandboxExecutionClient::new(core, config, clock, cache)
}

struct Hourly {
    client: SandboxExecutionClient,
    clock: Rc<RefCell<TestClock>>,
    cache: Rc<RefCell<Cache>>,
    eth: InstrumentAny,
    btc: InstrumentAny,
    _engine: Rc<RefCell<ExecutionEngine>>,
    _portfolio: Portfolio,
    rx: tokio::sync::mpsc::UnboundedReceiver<ExecutionEvent>,
    orders: u32,
}

impl Hourly {
    async fn new(start: u64) -> Self {
        *msgbus::get_message_bus().borrow_mut() = MessageBus::default();
        let clock = Rc::new(RefCell::new(TestClock::new()));
        clock.borrow_mut().set_time(start.into());
        let cache = Rc::new(RefCell::new(Cache::default()));
        let eth = hyperliquid_perpetual("ETH");
        let btc = hyperliquid_perpetual("BTC");
        cache.borrow_mut().add_instrument(eth.clone()).unwrap();
        cache.borrow_mut().add_instrument(btc.clone()).unwrap();
        let portfolio = Portfolio::new(clock.clone(), cache.clone(), None);
        let engine = Rc::new(RefCell::new(ExecutionEngine::new(
            clock.clone(),
            cache.clone(),
            None,
        )));
        ExecutionEngine::register_msgbus_handlers(&engine);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        nautilus_common::live::runner::replace_exec_event_sender(tx);
        let mut client = hourly_client(clock.clone(), cache.clone());
        client.enable_hourly_funding().unwrap();
        client.connect().await.unwrap();
        client.start().unwrap();
        Self {
            client,
            clock,
            cache,
            eth,
            btc,
            _engine: engine,
            _portfolio: portfolio,
            rx,
            orders: 0,
        }
    }

    fn at(&self, ns: u64) {
        self.clock.borrow_mut().set_time(ns.into());
    }

    fn now(&self) -> UnixNanos {
        self.clock.borrow().timestamp_ns()
    }

    fn drain(&mut self) {
        while let Ok(event) = self.rx.try_recv() {
            AsyncRunner::handle_exec_event(event);
        }
    }

    fn quote(&mut self, instrument: InstrumentId) {
        let now = self.now();
        let quote = QuoteTick::new(
            instrument,
            Price::from("4000.00"),
            Price::from("4000.00"),
            Quantity::from("1.000"),
            Quantity::from("1.000"),
            now,
            now,
        );
        self.cache.borrow_mut().add_quote(quote).unwrap();
        self.client.process_quote_tick(&quote).unwrap();
        self.drain();
    }

    fn rate(&mut self, instrument: InstrumentId, rate: Decimal) {
        let now = self.now();
        self.client
            .process_funding_rate(FundingRateUpdate::new(
                instrument,
                rate,
                Some(60),
                None,
                now,
                now,
            ))
            .unwrap();
        self.drain();
    }

    fn oracle(&mut self, instrument: InstrumentId, price: &str) {
        let now = self.now();
        self.client
            .process_index_price(IndexPriceUpdate::new(
                instrument,
                Price::from(price),
                now,
                now,
            ))
            .unwrap();
        self.drain();
    }

    fn mark(&mut self, instrument: InstrumentId, price: &str) {
        let now = self.now();
        self.client
            .process_mark_price(MarkPriceUpdate::new(
                instrument,
                Price::from(price),
                now,
                now,
            ))
            .unwrap();
        self.drain();
    }

    fn order(&mut self, instrument: InstrumentId, side: OrderSide, quantity: &str) {
        self.quote(instrument);
        self.orders += 1;
        let now = self.now();
        let order = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(TraderId::from("TESTER-001"))
            .instrument_id(instrument)
            .side(side)
            .quantity(Quantity::from(quantity))
            .price(Price::from("4000.00"))
            .time_in_force(TimeInForce::Ioc)
            .client_order_id(format!("HOURLY-{:03}", self.orders).as_str().into())
            .ts_init(now)
            .build();
        self.cache
            .borrow_mut()
            .add_order(order.clone(), None, Some(self.client.client_id()), false)
            .unwrap();
        self.client
            .submit_order(SubmitOrder::from_order(
                &order,
                TraderId::from("TESTER-001"),
                Some(self.client.client_id()),
                None,
                UUID4::new(),
                now,
            ))
            .unwrap();
        self.drain();
    }

    fn balance(&self) -> Money {
        self.cache
            .borrow()
            .account_owned(&account_id())
            .unwrap()
            .balance_total(Some(Currency::USDT()))
            .unwrap()
    }

    fn funding(&self, instrument: InstrumentId) -> Vec<Money> {
        let cache = self.cache.borrow();
        let positions = cache.positions_open(None, Some(&instrument), None, None, None);
        positions[0]
            .adjustments
            .iter()
            .filter_map(|adjustment| adjustment.pnl_change)
            .collect()
    }

    fn checkpoint(&self) -> FundingCheckpoint {
        self.client.funding_checkpoint().unwrap().unwrap()
    }

    fn context(&mut self, at: u64, rate: Decimal) {
        self.at(at);
        let (eth, btc) = (self.eth.id(), self.btc.id());
        self.rate(eth, rate);
        self.rate(btc, rate);
        self.oracle(eth, "4100.00");
        self.oracle(btc, "4000.00");
    }

    fn live(&mut self, at: u64) {
        self.at(at);
        let (eth, btc) = (self.eth.id(), self.btc.id());
        self.quote(eth);
        self.quote(btc);
    }
}

fn usdt(value: &str) -> Money {
    Money::from(format!("{value} USDT").as_str())
}

#[tokio::test(flavor = "current_thread")]
async fn hourly_funding_settles_open_positions_from_latest_live_context() {
    let mut hourly = Hourly::new(10 * HOUR + SECOND).await;
    let (eth, btc) = (hourly.eth.id(), hourly.btc.id());
    hourly.order(eth, OrderSide::Buy, "0.010");
    hourly.order(btc, OrderSide::Sell, "0.020");
    assert_eq!(
        hourly
            .checkpoint()
            .hourly()
            .unwrap()
            .settled_through
            .as_u64(),
        10 * HOUR
    );

    hourly.context(11 * HOUR - 30 * SECOND, Decimal::new(1, 4));
    hourly.live(11 * HOUR - SECOND);
    let before = hourly.balance();

    hourly.live(11 * HOUR);
    let first = hourly.checkpoint();
    assert_eq!(first.hourly().unwrap().settled_through.as_u64(), 11 * HOUR);
    assert_eq!(first.receipts().len(), 2);
    assert!(first.missed().is_empty());
    assert_eq!(hourly.funding(eth), vec![usdt("-0.00410000")]);
    assert_eq!(hourly.funding(btc), vec![usdt("0.00800000")]);
    assert_eq!(hourly.balance(), before + usdt("0.00390000"));

    hourly.context(12 * HOUR - 20 * SECOND, Decimal::new(1, 4));
    hourly.live(12 * HOUR - 2 * SECOND);
    hourly.live(12 * HOUR);
    assert_eq!(hourly.checkpoint().receipts().len(), 4);
    assert_eq!(
        hourly.funding(eth),
        vec![usdt("-0.00410000"), usdt("-0.00410000")]
    );

    hourly.at(12 * HOUR + 10 * SECOND);
    hourly.rate(eth, Decimal::new(5, 4));
    hourly.context(13 * HOUR - 30 * SECOND, Decimal::new(1, 4));
    hourly.rate(eth, Decimal::new(2, 4));
    hourly.live(13 * HOUR - SECOND);
    hourly.at(13 * HOUR);
    hourly.rate(eth, Decimal::new(9, 4));
    assert_eq!(hourly.funding(eth)[2], usdt("-0.00820000"));
    assert_eq!(
        hourly
            .checkpoint()
            .hourly()
            .unwrap()
            .settled_through
            .as_u64(),
        13 * HOUR
    );

    let settled = hourly.balance();
    hourly.live(14 * HOUR + SECOND);
    let stale = hourly.checkpoint();
    assert_eq!(stale.hourly().unwrap().settled_through.as_u64(), 14 * HOUR);
    assert_eq!(stale.missed().len(), 2);
    assert!(
        stale
            .missed()
            .iter()
            .all(|missed| missed.boundary.as_u64() == 14 * HOUR
                && missed.reason == MissedFundingReason::InputsUnavailable
                && missed.positions.len() == 1)
    );
    assert_eq!(hourly.balance(), settled);
    assert_eq!(hourly.funding(eth).len(), 3);

    let original = serde_json::to_value(&stale).unwrap();
    hourly.client.stop().unwrap();
    let mut restored = hourly_client(hourly.clock.clone(), hourly.cache.clone());
    restored.restore_account_quote_only().unwrap();
    restored
        .restore_funding(serde_json::from_value(original.clone()).unwrap())
        .unwrap();
    assert_eq!(
        serde_json::to_value(restored.funding_checkpoint().unwrap().unwrap()).unwrap(),
        original
    );
    hourly.at(17 * HOUR + 1_800 * SECOND);
    restored.connect().await.unwrap();
    restored.start().unwrap();
    for _ in 0..8 {
        hourly.drain();
    }
    let gap = restored.funding_checkpoint().unwrap().unwrap();
    assert_eq!(gap.hourly().unwrap().settled_through.as_u64(), 17 * HOUR);
    let mut stopped: Vec<_> = gap
        .missed()
        .iter()
        .filter(|missed| missed.reason == MissedFundingReason::OwnerStopped)
        .map(|missed| (missed.boundary.as_u64() / HOUR, missed.instrument_id))
        .collect();
    stopped.sort();
    let mut expected = vec![
        (15, eth),
        (15, btc),
        (16, eth),
        (16, btc),
        (17, eth),
        (17, btc),
    ];
    expected.sort();
    assert_eq!(stopped, expected);
    assert_eq!(hourly.balance(), settled);
    assert_eq!(gap.receipts().len(), stale.receipts().len());
    restored.stop().unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn hourly_funding_flat_hour_advances_and_matching_resumes() {
    let mut hourly = Hourly::new(10 * HOUR + SECOND).await;
    let eth = hourly.eth.id();
    hourly.live(11 * HOUR);
    let flat = hourly.checkpoint();
    assert_eq!(flat.hourly().unwrap().settled_through.as_u64(), 11 * HOUR);
    assert!(flat.receipts().is_empty() && flat.missed().is_empty());
    hourly.order(eth, OrderSide::Buy, "0.010");
    assert_eq!(
        hourly
            .cache
            .borrow()
            .positions_open(None, Some(&eth), None, None, None)
            .len(),
        1
    );
}

#[tokio::test(flavor = "current_thread")]
async fn hourly_funding_restore_refuses_changed_schedule_receipts_and_missed_records() {
    let mut hourly = Hourly::new(10 * HOUR + SECOND).await;
    let eth = hourly.eth.id();
    hourly.order(eth, OrderSide::Buy, "0.010");
    hourly.at(11 * HOUR - 30 * SECOND);
    hourly.rate(eth, Decimal::new(1, 4));
    hourly.oracle(eth, "4100.00");
    hourly.live(11 * HOUR - SECOND);
    hourly.live(11 * HOUR);
    hourly.live(12 * HOUR + SECOND);
    let original = serde_json::to_value(hourly.checkpoint()).unwrap();
    assert_eq!(original["receipts"].as_array().unwrap().len(), 1);
    assert_eq!(original["missed"].as_array().unwrap().len(), 1);
    hourly.client.stop().unwrap();

    let restore = |checkpoint: serde_json::Value| {
        let mut client = hourly_client(hourly.clock.clone(), hourly.cache.clone());
        client.restore_account_quote_only().unwrap();
        serde_json::from_value::<FundingCheckpoint>(checkpoint)
            .map_err(anyhow::Error::from)
            .and_then(|checkpoint| client.restore_funding(checkpoint))
    };
    assert!(restore(original.clone()).is_ok());

    let mut late_oracle = original.clone();
    late_oracle["receipts"][0]["price_cut"]["Index"]["ts_event"] = (11 * HOUR + 1).into();
    assert!(restore(late_oracle).is_err());

    let mut received_late_oracle = original.clone();
    received_late_oracle["receipts"][0]["price_cut"]["Index"]["ts_init"] = (11 * HOUR + 1).into();
    assert!(restore(received_late_oracle).is_err());

    let mut future_missed = original.clone();
    future_missed["missed"][0]["boundary"] = (13 * HOUR).into();
    assert!(restore(future_missed).is_err());

    let mut off_hour = original.clone();
    off_hour["hourly"]["settled_through"] = (12 * HOUR + 1).into();
    assert!(restore(off_hour).is_err());

    let mut unfunded = original;
    unfunded["receipts"] = serde_json::json!([]);
    assert!(restore(unfunded).is_err());
}

#[tokio::test(flavor = "current_thread")]
async fn hourly_funding_restores_a_position_reopened_after_its_settlement() {
    let mut hourly = Hourly::new(10 * HOUR + SECOND).await;
    let eth = hourly.eth.id();
    hourly.order(eth, OrderSide::Buy, "0.010");
    hourly.at(11 * HOUR - 30 * SECOND);
    hourly.rate(eth, Decimal::new(1, 4));
    hourly.oracle(eth, "4100.00");
    hourly.live(11 * HOUR - SECOND);
    hourly.live(11 * HOUR);
    assert_eq!(hourly.funding(eth).len(), 1);
    hourly.at(11 * HOUR + 10 * SECOND);
    hourly.order(eth, OrderSide::Sell, "0.010");
    hourly.at(11 * HOUR + 20 * SECOND);
    hourly.order(eth, OrderSide::Buy, "0.010");
    let reopened = serde_json::to_value(hourly.checkpoint()).unwrap();
    assert_eq!(reopened["receipts"].as_array().unwrap().len(), 1);
    assert_eq!(reopened["positions"].as_array().unwrap().len(), 1);
    assert!(
        reopened["positions"][0]["adjustments"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    hourly.client.stop().unwrap();

    let restore = |checkpoint: serde_json::Value| {
        let mut client = hourly_client(hourly.clock.clone(), hourly.cache.clone());
        client.restore_account_quote_only().unwrap();
        serde_json::from_value::<FundingCheckpoint>(checkpoint)
            .map_err(anyhow::Error::from)
            .and_then(|checkpoint| client.restore_funding(checkpoint))
    };
    restore(reopened).unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn hourly_funding_keeps_an_unchanged_rate_current_only_while_the_context_stream_is_live() {
    let mut hourly = Hourly::new(10 * HOUR + SECOND).await;
    let (eth, btc) = (hourly.eth.id(), hourly.btc.id());
    hourly.order(eth, OrderSide::Buy, "0.010");
    hourly.order(btc, OrderSide::Sell, "0.020");

    hourly.context(10 * HOUR + 10 * SECOND, Decimal::new(1, 4));
    hourly.at(11 * HOUR - 20 * SECOND);
    hourly.mark(eth, "4101.00");
    hourly.mark(btc, "4001.00");
    hourly.live(11 * HOUR - SECOND);
    hourly.live(11 * HOUR);
    let repeated = hourly.checkpoint();
    assert_eq!(repeated.receipts().len(), 2);
    assert!(repeated.missed().is_empty());
    assert_eq!(hourly.funding(eth), vec![usdt("-0.00410000")]);
    assert_eq!(hourly.funding(btc), vec![usdt("0.00800000")]);

    hourly.live(12 * HOUR - SECOND);
    hourly.live(12 * HOUR);
    let silent = hourly.checkpoint();
    assert_eq!(silent.receipts().len(), 2);
    assert_eq!(silent.missed().len(), 2);
    assert!(
        silent
            .missed()
            .iter()
            .all(|missed| missed.boundary.as_u64() == 12 * HOUR
                && missed.reason == MissedFundingReason::InputsUnavailable)
    );
    assert_eq!(hourly.funding(eth).len(), 1);
}
