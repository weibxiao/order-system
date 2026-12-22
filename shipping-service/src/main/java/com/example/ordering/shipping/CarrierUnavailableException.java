package com.example.ordering.shipping;

public class CarrierUnavailableException extends RuntimeException {
    public CarrierUnavailableException(String message) { super(message); }
}
