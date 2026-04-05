// SPDX-License-Identifier: MIT
pragma solidity ^0.8.20;

import "forge-std/Script.sol";
import "../src/CleanToken.sol";
import "../src/HoneypotToken.sol";

// Minimal interfaces for Uniswap V2
interface IUniswapV2Factory {
    function createPair(address tokenA, address tokenB) external returns (address pair);
    function getPair(address tokenA, address tokenB) external view returns (address pair);
}

interface IUniswapV2Router02 {
    function factory() external pure returns (address);
    function WETH() external pure returns (address);
    function addLiquidityETH(
        address token,
        uint amountTokenDesired,
        uint amountTokenMin,
        uint amountETHMin,
        address to,
        uint deadline
    ) external payable returns (uint amountToken, uint amountETH, uint liquidity);
}

interface IWETH {
    function deposit() external payable;
    function approve(address spender, uint256 amount) external returns (bool);
}

/// @notice Deploys Uniswap V2 Factory + Router, then test tokens with pools
contract DeployScript is Script {
    // Base Sepolia WETH
    address constant WETH = 0x4200000000000000000000000000000000000006;

    function run() external {
        uint256 deployerKey = vm.envUint("PRIVATE_KEY");
        address deployer = vm.addr(deployerKey);

        console.log("Deployer:", deployer);
        console.log("Balance:", deployer.balance);

        vm.startBroadcast(deployerKey);

        // Step 1: Deploy Uniswap V2 Factory
        // We use the compiled bytecode directly since the source has Solidity 0.5 constraints
        address factory = deployUniswapV2Factory(deployer);
        console.log("UniswapV2Factory:", factory);

        // Step 2: Deploy Uniswap V2 Router
        address router = deployUniswapV2Router(factory, WETH);
        console.log("UniswapV2Router:", router);

        // Step 3: Deploy CleanToken (1 million supply)
        CleanToken clean = new CleanToken("CleanCoin", "CLEAN", 1_000_000);
        console.log("CleanToken:", address(clean));

        // Step 4: Deploy HoneypotToken (1 million supply)
        HoneypotToken honeypot = new HoneypotToken("HoneypotCoin", "HONEY", 1_000_000);
        console.log("HoneypotToken:", address(honeypot));

        // Step 5: Create pools and add liquidity for CleanToken
        clean.approve(router, type(uint256).max);
        IUniswapV2Router02(router).addLiquidityETH{value: 0.01 ether}(
            address(clean),
            100_000 * 1e18, // 100k tokens
            0,
            0,
            deployer,
            block.timestamp + 300
        );
        address cleanPair = IUniswapV2Factory(factory).getPair(address(clean), WETH);
        console.log("CleanToken Pool:", cleanPair);

        // Step 6: Create pool and add liquidity for HoneypotToken
        honeypot.approve(router, type(uint256).max);
        IUniswapV2Router02(router).addLiquidityETH{value: 0.01 ether}(
            address(honeypot),
            100_000 * 1e18, // 100k tokens
            0,
            0,
            deployer,
            block.timestamp + 300
        );
        address honeypotPair = IUniswapV2Factory(factory).getPair(address(honeypot), WETH);
        console.log("HoneypotToken Pool:", honeypotPair);

        // Step 7: Mark the pool on honeypot so it blocks sells TO the pool
        honeypot.setPool(honeypotPair, true);

        vm.stopBroadcast();

        // Summary
        console.log("");
        console.log("=== DEPLOYMENT SUMMARY ===");
        console.log("Factory:         ", factory);
        console.log("Router:          ", router);
        console.log("WETH:            ", WETH);
        console.log("CleanToken:      ", address(clean));
        console.log("CleanToken Pool: ", cleanPair);
        console.log("HoneypotToken:   ", address(honeypot));
        console.log("Honeypot Pool:   ", honeypotPair);
        console.log("========================");
    }

    /// @dev Deploy UniswapV2Factory using pre-compiled bytecode
    function deployUniswapV2Factory(address feeToSetter) internal returns (address) {
        // Load factory bytecode from artifact
        bytes memory factoryBytecode = vm.getCode("UniswapV2Factory.sol:UniswapV2Factory");
        bytes memory constructorArgs = abi.encode(feeToSetter);
        bytes memory deployBytecode = abi.encodePacked(factoryBytecode, constructorArgs);

        address factory;
        assembly {
            factory := create(0, add(deployBytecode, 0x20), mload(deployBytecode))
        }
        require(factory != address(0), "Factory deployment failed");
        return factory;
    }

    /// @dev Deploy UniswapV2Router02 using pre-compiled bytecode
    function deployUniswapV2Router(address factory, address weth) internal returns (address) {
        bytes memory routerBytecode = vm.getCode("UniswapV2Router02.sol:UniswapV2Router02");
        bytes memory constructorArgs = abi.encode(factory, weth);
        bytes memory deployBytecode = abi.encodePacked(routerBytecode, constructorArgs);

        address router;
        assembly {
            router := create(0, add(deployBytecode, 0x20), mload(deployBytecode))
        }
        require(router != address(0), "Router deployment failed");
        return router;
    }
}
