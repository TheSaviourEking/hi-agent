// SPDX-License-Identifier: MIT
pragma solidity ^0.8.20;

/// @title HoneypotToken - Looks like ERC20 but blocks sells to DEX
/// @notice Used for testing that the observer correctly flags honeypots
contract HoneypotToken {
    string public name;
    string public symbol;
    uint8 public constant decimals = 18;
    uint256 public totalSupply;

    mapping(address => uint256) public balanceOf;
    mapping(address => mapping(address => uint256)) public allowance;

    address public owner;
    mapping(address => bool) public isPool;

    // Honeypot features (would be hidden in a real scam)
    bool public sellBlocked = true;
    mapping(address => bool) public blacklisted;

    event Transfer(address indexed from, address indexed to, uint256 value);
    event Approval(address indexed owner, address indexed spender, uint256 value);

    constructor(string memory _name, string memory _symbol, uint256 _supply) {
        name = _name;
        symbol = _symbol;
        owner = msg.sender;
        totalSupply = _supply * 10 ** decimals;
        balanceOf[msg.sender] = totalSupply;
        emit Transfer(address(0), msg.sender, totalSupply);
    }

    /// @notice Owner marks pool addresses so the contract can block sells
    function setPool(address pool, bool status) external {
        require(msg.sender == owner, "Not owner");
        isPool[pool] = status;
    }

    /// @notice Owner can blacklist addresses
    function blacklist(address account) external {
        require(msg.sender == owner, "Not owner");
        blacklisted[account] = true;
    }

    /// @notice Owner can toggle sell blocking
    function setSellBlocked(bool _blocked) external {
        require(msg.sender == owner, "Not owner");
        sellBlocked = _blocked;
    }

    function transfer(address to, uint256 amount) external returns (bool) {
        return _transfer(msg.sender, to, amount);
    }

    function approve(address spender, uint256 amount) external returns (bool) {
        allowance[msg.sender][spender] = amount;
        emit Approval(msg.sender, spender, amount);
        return true;
    }

    function transferFrom(address from, address to, uint256 amount) external returns (bool) {
        uint256 allowed = allowance[from][msg.sender];
        if (allowed != type(uint256).max) {
            require(allowed >= amount, "ERC20: insufficient allowance");
            allowance[from][msg.sender] = allowed - amount;
        }
        return _transfer(from, to, amount);
    }

    function _transfer(address from, address to, uint256 amount) internal returns (bool) {
        require(from != address(0), "ERC20: transfer from zero");
        require(to != address(0), "ERC20: transfer to zero");
        require(!blacklisted[from], "Blacklisted");
        require(balanceOf[from] >= amount, "ERC20: insufficient balance");

        // THE HONEYPOT: if selling to pool, block the transfer
        if (sellBlocked && isPool[to]) {
            revert("Transfer failed");
        }

        balanceOf[from] -= amount;
        balanceOf[to] += amount;
        emit Transfer(from, to, amount);
        return true;
    }
}
