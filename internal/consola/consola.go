package consola

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"

	"github.com/ezemati/tp-so-go/internal/api"
)

// Limit the in-memory expansion of a program before encoding it as JSON.
const maxInstructions = 1 << 20

func Run(ctx context.Context, cfg Config, args []string) error {
	if len(args) != 2 {
		return fmt.Errorf("usage: consola <program-file> <size>")
	}
	path := args[0]
	processSize, err := strconv.ParseUint(args[1], 10, 32)
	if err != nil || processSize == 0 {
		return fmt.Errorf("invalid process size %q: expected a positive 32-bit unsigned integer", args[1])
	}
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	instructions, err := parseProgram(file)
	file.Close()
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	program := api.Submission{Size: uint32(processSize), Instructions: instructions}
	if err := program.Validate(); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return api.NewKernelClient(cfg.KernelURL).Submit(ctx, program)
}

func parseProgram(r io.Reader) ([]api.Instruction, error) {
	var instructions []api.Instruction
	scanner := bufio.NewScanner(r)
	for lineNumber := 1; scanner.Scan(); lineNumber++ {
		text := strings.TrimSpace(scanner.Text())
		if text == "" || strings.HasPrefix(text, "//") {
			continue
		}
		instruction, repeatCount, err := parseInstruction(strings.Fields(text))
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", lineNumber, err)
		}
		if repeatCount > uint32(maxInstructions-len(instructions)) {
			return nil, fmt.Errorf("line %d: program exceeds %d expanded instructions", lineNumber, maxInstructions)
		}
		for range repeatCount {
			instructions = append(instructions, instruction)
		}
	}
	return instructions, scanner.Err()
}

func parseInstruction(fields []string) (api.Instruction, uint32, error) {
	op := api.Opcode(strings.ToUpper(fields[0]))
	argCount := op.ArgCount()
	if argCount < 0 {
		return api.Instruction{}, 0, fmt.Errorf("unknown opcode %q", fields[0])
	}
	if op == api.OpNoOp {
		argCount = 1
	}
	if len(fields)-1 != argCount {
		return api.Instruction{}, 0, fmt.Errorf("%s expects %d arguments", op, argCount)
	}
	instruction := api.Instruction{Op: op}
	for _, arg := range fields[1:] {
		value, err := strconv.ParseUint(arg, 10, 32)
		if err != nil {
			return api.Instruction{}, 0, err
		}
		if op == api.OpNoOp {
			return instruction, uint32(value), nil
		}
		instruction.Args = append(instruction.Args, uint32(value))
	}
	return instruction, 1, nil
}
