let runs = 0
function sum(a, b) {
    return a + b
}
function mul(a, b) {
    return a * b
}
setTimeout((...args) => {
    runs++
    if (args.length !== 2 || args[0] !== "a" || args[1] !== 2) {
        throw new Error(`args = ${JSON.stringify(args)}, want ["a",2]`)
    }
}, 1, "a", 2)

let x = sum(1, 2)
let y = mul(3, 4)