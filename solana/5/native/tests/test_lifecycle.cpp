#include "oracle/order_lifecycle.hpp"

#include <cassert>
#include <cmath>
#include <iostream>

int main() {
    oracle::OrderLedger ledger;

    oracle::Event rendered;
    rendered.fields = {
        {"kind", "order_rendered"},
        {"recv_ns", "1"},
        {"client_order_id", "client-1"},
        {"ticker", "KXSOL"},
        {"transition_group", "transition-1"},
        {"thesis_id", "thesis-1-YES"},
        {"side", "YES"},
        {"action", "BUY"},
        {"quantity", "2"},
        {"reference_price", "0.42"},
    };
    const auto audit_one = ledger.apply(rendered);
    assert(audit_one.get("recognized") == "true");
    assert(ledger.orders().size() == 1);
    assert(ledger.orders().at("client-1").status == "rendered");

    oracle::Event fill;
    fill.fields = {
        {"kind", "fill"},
        {"recv_ns", "2"},
        {"client_order_id", "client-1"},
        {"fill_id", "fill-1"},
        {"side", "YES"},
        {"action", "BUY"},
        {"fill_quantity", "2"},
        {"fill_price", "0.41"},
        {"fee", "0.01"},
        {"status", "filled"},
    };
    const auto audit_two = ledger.apply(fill);
    assert(audit_two.get("recognized") == "true");
    assert(std::abs(ledger.inventory().yes_qty - 2.0) < 1e-12);
    assert(std::abs(ledger.inventory().cash + 0.83) < 1e-12);
    assert(ledger.orders().at("client-1").status == "filled");

    // A duplicate exchange fill witness must be idempotent.
    ledger.apply(fill);
    assert(std::abs(ledger.inventory().yes_qty - 2.0) < 1e-12);

    oracle::Event snapshot;
    snapshot.fields = {
        {"kind", "position_snapshot"},
        {"recv_ns", "3"},
        {"yes_qty", "2"},
        {"no_qty", "0"},
        {"yes_avg", "0.41"},
        {"cash", "-0.83"},
    };
    const auto audit_three = ledger.apply(snapshot);
    assert(audit_three.get("recognized") == "true");
    assert(ledger.anomaly_count() == 0);

    oracle::Event malformed;
    malformed.fields = {{"kind", "order_ack"}, {"recv_ns", "4"}};
    const auto audit_four = ledger.apply(malformed);
    assert(audit_four.get("recognized") == "false");
    assert(ledger.anomaly_count() == 1);
    assert(!ledger.last_anomaly().empty());

    const std::string snapshot_text = ledger.snapshot_tsv();
    assert(snapshot_text.find("client-1") != std::string::npos);
    assert(snapshot_text.find("filled") != std::string::npos);

    std::cout << "order lifecycle tests passed\n";
}
