"""XSD encode checks for receive_payment / bill_payment_check Add requests."""

from __future__ import annotations

from target_qbwc.sinks import BillPaymentChecksSink, ReceivePaymentsSink
from target_qbwc.tests.conftest import make_sink


def test_receive_payment_add_encodes_against_xsd(target_config):
    """ETL-shaped ReceivePaymentAdd payload validates against qbXML XSD."""
    sink = make_sink(ReceivePaymentsSink, target_config)
    payload = {
        "CustomerRef": {"FullName": "HG-TGT-ENTITY-001"},
        "TxnDate": "2026-08-12",
        "RefNumber": "HG-PAY-AR-001",
        "TotalAmount": "24.99",
        "DepositToAccountRef": {"FullName": "Undeposited Funds"},
        "AppliedToTxnAdd": [
            {"TxnID": "80000001-1234567890", "PaymentAmount": "24.99"},
        ],
    }
    request_element = sink._build_request_element(payload, 0)

    assert sink._validate_request_element(request_element) is None
    assert "ReceivePaymentAddRq" in request_element
    assert request_element["ReceivePaymentAddRq"]["ReceivePaymentAdd"] == payload


def test_bill_payment_check_add_with_refnumber_encodes_against_xsd(target_config):
    """BillPaymentCheckAdd with RefNumber (≤11) validates against qbXML XSD."""
    sink = make_sink(BillPaymentChecksSink, target_config)
    payload = {
        "PayeeEntityRef": {"FullName": "HG-TGT-VEND-ENTITY-001"},
        "TxnDate": "2026-08-12",
        "BankAccountRef": {"FullName": "BankAcct"},
        "RefNumber": "HG-PAY-AP01",
        "AppliedToTxnAdd": [
            {"TxnID": "80000002-1234567890", "PaymentAmount": "37.50"},
        ],
    }
    request_element = sink._build_request_element(payload, 0)

    assert sink._validate_request_element(request_element) is None


def test_bill_payment_check_add_with_is_to_be_printed_encodes_against_xsd(target_config):
    """BillPaymentCheckAdd with IsToBePrinted (no RefNumber) validates against XSD."""
    sink = make_sink(BillPaymentChecksSink, target_config)
    payload = {
        "PayeeEntityRef": {"FullName": "HG-TGT-VEND-ENTITY-002"},
        "TxnDate": "2026-08-12",
        "BankAccountRef": {"FullName": "BankAcct"},
        "IsToBePrinted": True,
        "AppliedToTxnAdd": [
            {"TxnID": "80000003-1234567890", "PaymentAmount": "18.00"},
        ],
    }
    request_element = sink._build_request_element(payload, 0)

    assert sink._validate_request_element(request_element) is None


def test_bill_payment_check_rejects_overlong_refnumber(target_config):
    """AP RefNumber maxLength is 11; longer values fail XSD encode."""
    sink = make_sink(BillPaymentChecksSink, target_config)
    payload = {
        "PayeeEntityRef": {"FullName": "HG-TGT-VEND-ENTITY-001"},
        "BankAccountRef": {"FullName": "BankAcct"},
        "RefNumber": "THIS-IS-TOO-LONG",
        "AppliedToTxnAdd": [
            {"TxnID": "80000002-1234567890", "PaymentAmount": "10.00"},
        ],
    }
    request_element = sink._build_request_element(payload, 0)
    error = sink._validate_request_element(request_element)

    assert error is not None
    assert "RefNumber" in str(error) or "11" in str(error)


def test_receive_payment_set_credit_encodes_against_xsd(target_config):
    """AR SetCredit apply (TotalAmount 0) validates against qbXML XSD."""
    sink = make_sink(ReceivePaymentsSink, target_config)
    payload = {
        "CustomerRef": {"FullName": "HG-TGT-ENTITY-001"},
        "TxnDate": "2026-07-01",
        "TotalAmount": "0.00",
        "AppliedToTxnAdd": [
            {
                "TxnID": "80000001-1234567890",
                "SetCredit": {
                    "CreditTxnID": "80000010-1234567890",
                    "AppliedAmount": "25.50",
                },
            }
        ],
    }
    request_element = sink._build_request_element(payload, 0)

    assert sink._validate_request_element(request_element) is None
    assert (
        request_element["ReceivePaymentAddRq"]["ReceivePaymentAdd"]["AppliedToTxnAdd"][0][
            "SetCredit"
        ]["CreditTxnID"]
        == "80000010-1234567890"
    )


def test_bill_payment_check_set_credit_encodes_against_xsd(target_config):
    """AP SetCredit apply (no PaymentAmount) validates against qbXML XSD."""
    sink = make_sink(BillPaymentChecksSink, target_config)
    payload = {
        "PayeeEntityRef": {"FullName": "HG-TGT-VEND-ENTITY-001"},
        "TxnDate": "2026-07-01",
        "BankAccountRef": {"FullName": "BankAcct"},
        "IsToBePrinted": False,
        "AppliedToTxnAdd": [
            {
                "TxnID": "80000002-1234567890",
                "SetCredit": {
                    "CreditTxnID": "80000020-1234567890",
                    "AppliedAmount": "40.00",
                },
            }
        ],
    }
    request_element = sink._build_request_element(payload, 0)

    assert sink._validate_request_element(request_element) is None
    assert (
        request_element["BillPaymentCheckAddRq"]["BillPaymentCheckAdd"][
            "AppliedToTxnAdd"
        ][0]["SetCredit"]["CreditTxnID"]
        == "80000020-1234567890"
    )
